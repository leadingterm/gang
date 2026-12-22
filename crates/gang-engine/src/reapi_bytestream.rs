//! `google.bytestream.ByteStream` gRPC service over [`gang_spi::ContentStore`].
//!
//! Supports streaming `Read` (identity ranges and ZSTD suffixes at uncompressed offsets),
//! resumable streaming `Write` (with sequential `write_offset`, `finish_write`,
//! and bounded `size + 1` ZSTD decompression), and
//! `QueryWriteStatus`, all bounded by [`InflightBlobBudget`] (`max_inflight_blob_bytes`).

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::StreamExt as _;
use futures::stream::{self, BoxStream};
use gang_cas::{
    Compression, DEFAULT_ZSTD_LEVEL, FrameBudget, ResourceName, ZstdDecoder, compress_zstd_stream,
    decompress_zstd_bounded,
};
use gang_reapi::google::bytestream::byte_stream_server::{ByteStream, ByteStreamServer};
use gang_reapi::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse,
};
use gang_spi::{
    BlobStream, ByteRange, ContentStore, PortError, Rejection, UploadAppend, UploadSessionStore,
};
use gang_types::{Digest, NonZeroBytes};
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status, Streaming};

use crate::reapi_cas::{BlobPermit, InflightBlobBudget, map_port_error};

const STAGE_CHUNK_BYTES: usize = 4 * 1024 * 1024;
const IDLE_STAGE_FLUSH: Duration = Duration::from_millis(500);
const IDLE_FINAL_TIMEOUT: Duration = Duration::from_secs(10);

const DEFAULT_READ_CHUNK: NonZeroBytes = NonZeroBytes::kib(64);
const DEFAULT_MAX_PENDING_UPLOADS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1023);

/// Configuration for [`ByteStreamService`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteStreamConfig {
    /// Target chunk size emitted per `ByteStream.Read` response frame (`[server] read_chunk`).
    pub read_chunk: NonZeroBytes,
    /// Maximum number of concurrent upload RPCs. Paused prefixes live in shared staging.
    pub max_pending_uploads: NonZeroUsize,
}

impl Default for ByteStreamConfig {
    fn default() -> Self {
        Self {
            read_chunk: DEFAULT_READ_CHUNK,
            max_pending_uploads: DEFAULT_MAX_PENDING_UPLOADS,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct UploadKey {
    compression: Compression,
    digest: Digest,
}

impl UploadKey {
    fn from_resource(resource: &ResourceName) -> Result<Self, Status> {
        match resource {
            ResourceName::Upload {
                compression,
                digest,
                ..
            } => Ok(Self {
                compression: *compression,
                digest: *digest,
            }),
            ResourceName::Blob { .. } => Err(Status::invalid_argument(
                "ByteStream.Write requires an uploads/... resource name",
            )),
        }
    }
}

struct UploadProgress {
    session: Digest,
    decoded_offset: u64,
    staged_offset: u64,
    session_touched: bool,
    buffer: UploadBuffer,
    initial_offset: u64,
    wire_offset: i64,
    // `decoder` precedes `decoder_permit` and `decoder_work_permit` so libzstd buffers drop
    // before releasing budget bytes.
    decoder: Option<ZstdDecoder>,
    decoder_permit: Option<BlobPermit>,
    decoder_work_permit: Option<BlobPermit>,
}

impl UploadProgress {
    fn work_floor(&self) -> usize {
        self.decoder_work_permit.as_ref().map_or(0, |permit| {
            usize::try_from(permit.bytes()).unwrap_or(usize::MAX)
        })
    }

    fn shrink_buffer_to_capacity(&mut self) {
        self.buffer.shrink_above(self.work_floor());
    }

    fn release_decoder(&mut self) {
        self.decoder = None;
        self.decoder_permit = None;
        if let Some(work) = self.decoder_work_permit.take() {
            self.buffer.add_permit(work);
        }
        self.buffer.shrink_to_capacity();
    }
}

/// Shutdown handle for waiting for [`ByteStreamService`] uploads after transport drain.
#[derive(Debug, Clone)]
pub struct ByteStreamShutdown {
    slots: Arc<Semaphore>,
    capacity: u32,
}

impl ByteStreamShutdown {
    /// Waits for in-flight RPCs and closes upload admission. Call after HTTP/2 drain;
    /// interrupted RPCs retain durable staging for a subsequent controller.
    pub async fn shutdown(&self) {
        let _drained = self.slots.acquire_many(self.capacity).await;
        self.slots.close();
    }
}

/// `google.bytestream.ByteStream` gRPC server backed by a [`ContentStore`].
#[derive(Clone)]
pub struct ByteStreamService<C, U> {
    store: Arc<C>,
    sessions: Arc<U>,
    budget: InflightBlobBudget,
    config: ByteStreamConfig,
    uploads: ByteStreamShutdown,
    idle_stage_flush: Duration,
    idle_final_timeout: Duration,
}

impl<C: ContentStore, U: UploadSessionStore> std::fmt::Debug for ByteStreamService<C, U> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ByteStreamService")
            .field("store", &self.store)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<C: ContentStore, U: UploadSessionStore> ByteStreamService<C, U> {
    /// Creates a [`ByteStreamService`] backed by `store`, `budget`, and `config`.
    #[must_use]
    pub fn new(
        store: Arc<C>,
        sessions: Arc<U>,
        budget: InflightBlobBudget,
        config: ByteStreamConfig,
    ) -> Self {
        Self {
            store,
            sessions,
            budget,
            config,
            idle_stage_flush: IDLE_STAGE_FLUSH,
            idle_final_timeout: IDLE_FINAL_TIMEOUT,
            uploads: ByteStreamShutdown {
                capacity: u32::try_from(config.max_pending_uploads.get()).unwrap_or(u32::MAX),
                slots: Arc::new(Semaphore::new(
                    config.max_pending_uploads.get().min(u32::MAX as usize),
                )),
            },
        }
    }

    /// Creates a [`ByteStreamService`] with default [`ByteStreamConfig`].
    #[must_use]
    pub fn with_defaults(store: Arc<C>, sessions: Arc<U>, budget: InflightBlobBudget) -> Self {
        Self::new(store, sessions, budget, ByteStreamConfig::default())
    }

    #[cfg(test)]
    fn with_idle_timeouts(mut self, stage: Duration, final_byte: Duration) -> Self {
        self.idle_stage_flush = stage;
        self.idle_final_timeout = final_byte;
        self
    }

    /// Returns a handle that waits for upload RPCs after transport drain.
    #[must_use]
    pub fn shutdown_handle(&self) -> ByteStreamShutdown {
        self.uploads.clone()
    }

    /// Waits for upload RPCs after transport drain and closes upload admission.
    pub async fn shutdown(&self) {
        self.uploads.shutdown().await;
    }

    /// Wraps this service in a tonic [`ByteStreamServer`].
    #[must_use]
    pub fn into_server(self) -> ByteStreamServer<Self> {
        ByteStreamServer::new(self)
    }

    fn effective_read_chunk(&self) -> usize {
        let configured = self.config.read_chunk.get().as_usize().max(1);
        let cap = usize::try_from(self.budget.capacity())
            .unwrap_or(usize::MAX)
            .max(1);
        configured.min(cap)
    }

    async fn committed_status(
        &self,
        digest: Digest,
    ) -> Result<Option<QueryWriteStatusResponse>, Status> {
        let mut missing = Vec::new();
        self.store
            .find_missing(&[digest], &mut missing)
            .await
            .map_err(|error| map_port_error(&error))?;
        if !missing.is_empty() {
            return Ok(None);
        }
        Ok(Some(QueryWriteStatusResponse {
            committed_size: i64::try_from(digest.size())
                .map_err(|_| Status::out_of_range("blob size exceeds upload offset range"))?,
            complete: true,
        }))
    }

    async fn read_identity(
        &self,
        digest: Digest,
        offset: u64,
        limit: Option<NonZeroU64>,
    ) -> Result<BoxStream<'static, Result<ReadResponse, Status>>, Status> {
        if digest.is_empty() {
            if offset > 0 {
                return Err(Status::out_of_range(
                    "read_offset exceeds empty blob size 0",
                ));
            }
            return Ok(Box::pin(stream::empty()));
        }

        let range = ByteRange { offset, limit };
        let Some(blob_stream) = self
            .store
            .read(digest, range)
            .await
            .map_err(|err| map_port_error(&err))?
        else {
            return Err(Status::not_found(format!("blob {digest} not found")));
        };

        if blob_stream.size == 0 {
            return Ok(Box::pin(stream::empty()));
        }

        Ok(rechunk_and_budget_stream(
            blob_stream.chunks,
            self.effective_read_chunk(),
            self.budget.clone(),
        ))
    }

    async fn read_zstd(
        &self,
        digest: Digest,
        offset: u64,
    ) -> Result<BoxStream<'static, Result<ReadResponse, Status>>, Status> {
        if offset > digest.size() {
            return Err(Status::out_of_range(format!(
                "read_offset {offset} exceeds uncompressed blob size {}",
                digest.size()
            )));
        }

        let blob_stream = if digest.is_empty() {
            BlobStream::empty()
        } else {
            self.store
                .read(
                    digest,
                    ByteRange {
                        offset,
                        limit: None,
                    },
                )
                .await
                .map_err(|err| map_port_error(&err))?
                .ok_or_else(|| Status::not_found(format!("blob {digest} not found")))?
        };

        let compressed_stream = compress_zstd_stream(blob_stream.chunks, DEFAULT_ZSTD_LEVEL);
        Ok(rechunk_and_budget_stream(
            compressed_stream,
            self.effective_read_chunk(),
            self.budget.clone(),
        ))
    }

    async fn flush_upload(
        &self,
        progress: &mut UploadProgress,
        length: usize,
    ) -> Result<(), Status> {
        let bytes = if length == progress.buffer.bytes.len() {
            std::mem::take(&mut progress.buffer.bytes).freeze()
        } else {
            let tail = BytesMut::from(&progress.buffer.bytes[length..]);
            progress.buffer.bytes.truncate(length);
            std::mem::replace(&mut progress.buffer.bytes, tail).freeze()
        };
        match self
            .sessions
            .append(progress.session, progress.staged_offset, bytes)
            .await
            .map_err(|error| map_port_error(&error))?
        {
            UploadAppend::Appended => {
                progress.staged_offset = progress
                    .staged_offset
                    .checked_add(u64::try_from(length).unwrap_or(u64::MAX))
                    .ok_or_else(|| Status::out_of_range("upload offset overflow"))?;
                progress.session_touched = true;
                progress.shrink_buffer_to_capacity();
                Ok(())
            }
            UploadAppend::Conflict => Err(Status::aborted("upload prefix changed concurrently")),
        }
    }

    async fn reserve_decoder_frame(
        &self,
        progress: &mut UploadProgress,
        data: &mut Bytes,
    ) -> Result<bool, Status> {
        let Some(decoder) = progress.decoder.as_mut() else {
            return Ok(true);
        };
        let (consumed, required_bytes) = match decoder
            .prepare_frame(data)
            .map_err(|error| map_port_error(&error))?
        {
            FrameBudget::NeedMore { consumed } => {
                *data = data.slice(consumed..);
                return Ok(false);
            }
            FrameBudget::Ready {
                consumed,
                required_bytes,
            } => (consumed, required_bytes),
        };
        *data = data.slice(consumed..);
        let work_bytes = u64::try_from(stage_chunk_size(&self.budget)).unwrap_or(u64::MAX);
        let reserved = progress
            .decoder_permit
            .as_ref()
            .map_or(0, BlobPermit::bytes);
        let work_reserved = progress
            .decoder_work_permit
            .as_ref()
            .map_or(0, BlobPermit::bytes);
        if required_bytes <= reserved && work_bytes <= work_reserved {
            return Ok(true);
        }
        let extra_decoder = required_bytes.saturating_sub(reserved);
        let extra_work = work_bytes.saturating_sub(work_reserved);
        if let Some((decoder_permit, work_permit)) =
            self.budget.try_acquire_pair(extra_decoder, extra_work)?
        {
            if extra_decoder > 0 {
                merge_permit(&mut progress.decoder_permit, decoder_permit);
            }
            if extra_work > 0 {
                merge_permit(&mut progress.decoder_work_permit, work_permit);
            }
            return Ok(true);
        }
        // Release every held permit (buffered tail, libzstd decoder, and working chunk)
        // before blocking on the byte budget so a stream never holds and waits.
        if !progress.buffer.bytes.is_empty() {
            let length = progress.buffer.bytes.len();
            self.flush_upload(progress, length).await?;
        }
        if let Some(decoder) = progress.decoder.as_mut() {
            decoder.release_for_next_frame();
        }
        progress.buffer.permit = None;
        progress.decoder_permit = None;
        progress.decoder_work_permit = None;
        let (decoder_permit, work_permit) =
            self.budget.acquire_pair(required_bytes, work_bytes).await?;
        progress.decoder_permit = Some(decoder_permit);
        progress.decoder_work_permit = Some(work_permit);
        Ok(true)
    }

    /// Reserves, for a compressed upload whose bytes are all in `data`, the budget of the most
    /// demanding frame it holds, so the decoder takes no budget while the store writes. Frames
    /// are found from their headers alone; a cut-short last frame fails the write later.
    async fn reserve_largest_frame(
        &self,
        progress: &mut UploadProgress,
        data: &Bytes,
        limit: u64,
    ) -> Result<(), Status> {
        if progress.decoder.is_none() {
            return Ok(());
        }
        let work_bytes = stage_chunk_size(&self.budget);
        let chunk = NonZeroUsize::new(work_bytes).unwrap_or(NonZeroUsize::MIN);
        let Some(required) = gang_cas::max_frame_budget(limit, chunk, data)
            .map_err(|error| map_port_error(&error))?
        else {
            return Ok(());
        };
        let (decoder_permit, work_permit) = self
            .budget
            .acquire_pair(required, u64::try_from(work_bytes).unwrap_or(u64::MAX))
            .await?;
        progress.decoder_permit = Some(decoder_permit);
        progress.decoder_work_permit = Some(work_permit);
        Ok(())
    }

    async fn stage_request(
        &self,
        progress: &mut UploadProgress,
        mut data: Bytes,
        digest: Digest,
    ) -> Result<(), Status> {
        let stage_target = stage_target(&self.budget);
        let chunk_size = stage_chunk_size(&self.budget);
        loop {
            if progress.decoder.is_some()
                && !self.reserve_decoder_frame(progress, &mut data).await?
            {
                return Ok(());
            }
            let remaining = digest.size().saturating_sub(progress.decoded_offset);
            if progress.decoder.is_none()
                && u64::try_from(data.len()).unwrap_or(u64::MAX) > remaining
            {
                return Err(Status::invalid_argument("upload exceeds digest size"));
            }
            let need = if progress.decoder.is_some() {
                usize::try_from(remaining)
                    .unwrap_or(usize::MAX)
                    .min(chunk_size)
            } else {
                data.len().min(chunk_size)
            };
            // A frame checksum can arrive after all plain bytes. The decoder rejects
            // any further output itself; never checkpoint the final byte to read it.
            let target_cap = if remaining == 0 && progress.decoder.is_some() {
                None
            } else {
                Some(self.reserve_upload(progress, need, stage_target).await?)
            };
            let (consumed, plain, drain, next_header) = if let Some(decoder) = &mut progress.decoder
            {
                let (consumed, plain) = decoder
                    .decode(&data)
                    .map_err(|error| map_port_error(&error))?;
                let plain = Bytes::copy_from_slice(plain);
                let drain = !plain.is_empty() && !decoder.frame_complete();
                (consumed, plain, drain, decoder.needs_header())
            } else {
                (need, data.slice(..need), false, false)
            };
            let produced = plain.len();
            if u64::try_from(produced).unwrap_or(u64::MAX) > remaining {
                return Err(Status::invalid_argument("upload exceeds digest size"));
            }
            if produced > 0 {
                if let Some(target_cap) = target_cap {
                    progress.buffer.grow_to(target_cap);
                }
                progress.buffer.bytes.extend_from_slice(&plain);
            } else {
                progress.shrink_buffer_to_capacity();
            }
            progress.decoded_offset = progress
                .staged_offset
                .checked_add(u64::try_from(progress.buffer.bytes.len()).unwrap_or(u64::MAX))
                .ok_or_else(|| Status::out_of_range("upload offset overflow"))?;
            data = data.slice(consumed..);
            if data.is_empty() && !drain {
                return Ok(());
            }
            if consumed == 0 && produced == 0 && !next_header {
                return Err(Status::invalid_argument(
                    "compressed upload made no progress",
                ));
            }
        }
    }

    async fn reserve_upload(
        &self,
        progress: &mut UploadProgress,
        need: usize,
        stage_target: usize,
    ) -> Result<usize, Status> {
        let floor = progress.work_floor();
        let total_reserved = floor.saturating_add(progress.buffer.reserved());
        let required = progress.buffer.bytes.len().saturating_add(need);
        let current_cap = progress.buffer.bytes.capacity();
        if required <= current_cap && total_reserved >= current_cap {
            return Ok(current_cap);
        }
        if !progress.buffer.bytes.is_empty() {
            let target_cap = required.next_power_of_two();
            if required <= stage_target && target_cap <= stage_target {
                let extra = target_cap.saturating_sub(total_reserved);
                if extra == 0 {
                    return Ok(target_cap);
                }
                let reservation = u64::try_from(extra).unwrap_or(u64::MAX);
                if let Some(permit) = self.budget.try_acquire(reservation)? {
                    progress.buffer.add_permit(permit);
                    return Ok(target_cap);
                }
            }
            // There is still decoded output to come, so this checkpoint is strictly
            // shorter than the digest. Release every buffer permit before continuing.
            let length = progress.buffer.bytes.len();
            self.flush_upload(progress, length).await?;
        }
        let target_cap = need.next_power_of_two().min(stage_target);
        let extra = target_cap.saturating_sub(floor.saturating_add(progress.buffer.reserved()));
        if extra > 0 {
            let reservation = u64::try_from(extra).unwrap_or(u64::MAX);
            let permit = self.budget.acquire(reservation).await?;
            progress.buffer.add_permit(permit);
        }
        Ok(target_cap)
    }

    async fn upload_progress(
        &self,
        session: Digest,
        key: &UploadKey,
        first_offset: i64,
    ) -> Result<UploadProgress, Status> {
        let resume_offset = u64::try_from(first_offset)
            .map_err(|_| Status::invalid_argument("resume offset cannot be negative"))?;
        let offset = if resume_offset == 0 {
            if self
                .sessions
                .append(session, 0, Bytes::new())
                .await
                .map_err(|error| map_port_error(&error))?
                == UploadAppend::Conflict
            {
                return Err(Status::aborted(
                    "upload prefix advanced; query status and retry",
                ));
            }
            0
        } else {
            self.sessions
                .load(session, upload_chunk_size_nz(&self.budget))
                .await
                .map_err(|error| map_port_error(&error))?
                .map_or(0, |prefix| prefix.size)
        };
        if offset > key.digest.size() || resume_offset > offset {
            return Err(Status::invalid_argument(
                "resume offset exceeds committed decoded prefix or prefix exceeds digest size",
            ));
        }
        if resume_offset < offset {
            return Err(Status::aborted(
                "upload prefix advanced; query status and retry",
            ));
        }
        let mut progress = UploadProgress {
            session,
            decoded_offset: offset,
            staged_offset: offset,
            session_touched: true,
            buffer: UploadBuffer::default(),
            initial_offset: offset,
            wire_offset: first_offset,
            decoder: upload_decoder(key.compression, key.digest.size() - offset, &self.budget)
                .map_err(|error| map_port_error(&error))?,
            decoder_permit: None,
            decoder_work_permit: None,
        };
        if resume_offset > 0 {
            self.flush_upload(&mut progress, 0).await?;
        }
        Ok(progress)
    }

    async fn finish_upload(
        &self,
        progress: &mut UploadProgress,
        digest: Digest,
    ) -> Result<(), Status> {
        let empty_finalization = progress.initial_offset == digest.size()
            && u64::try_from(progress.wire_offset).ok() == Some(progress.initial_offset);
        if progress.decoded_offset != digest.size()
            || (!empty_finalization
                && progress
                    .decoder
                    .as_ref()
                    .is_some_and(|decoder| !decoder.frame_complete()))
        {
            return Err(Status::invalid_argument(
                "upload ended before the complete blob or ZSTD frame",
            ));
        }
        progress.release_decoder();
        let work_permit = self.replay_permit(progress).await?;
        let prefix = if progress.staged_offset > 0 {
            let reserved = work_permit.as_ref().map_or(0, BlobPermit::bytes);
            let bound = usize::try_from(reserved)
                .ok()
                .and_then(NonZeroUsize::new)
                .ok_or_else(|| Status::resource_exhausted("missing upload replay reservation"))?;
            let prefix = self
                .sessions
                .load(progress.session, bound)
                .await
                .map_err(|error| map_port_error(&error))?
                .ok_or_else(|| Status::aborted("upload prefix disappeared"))?;
            if prefix.size != progress.staged_offset {
                return Err(Status::aborted("upload prefix changed concurrently"));
            }
            Some(prefix)
        } else {
            None
        };
        let body = BlobStream {
            size: digest.size(),
            chunks: replay_upload(prefix, std::mem::take(&mut progress.buffer), work_permit),
        };
        self.store
            .write(digest, body)
            .await
            .map_err(|error| map_port_error(&error))?;
        self.sessions
            .remove(progress.session)
            .await
            .map_err(|error| map_port_error(&error))?;
        Ok(())
    }

    async fn replay_permit(
        &self,
        progress: &mut UploadProgress,
    ) -> Result<Option<BlobPermit>, Status> {
        if progress.staged_offset == 0 {
            return Ok(None);
        }
        let preferred = u64::try_from(replay_chunk_size(&self.budget)).unwrap_or(u64::MAX);
        let fallback = u64::try_from(upload_chunk_size(&self.budget)).unwrap_or(u64::MAX);
        let mut permit = self.budget.try_acquire(preferred)?;
        if permit.is_none() && fallback < preferred {
            permit = self.budget.try_acquire(fallback)?;
        }
        if permit.is_none() && progress.buffer.bytes.len() > 1 {
            let length = progress.buffer.bytes.len() - 1;
            self.flush_upload(progress, length).await?;
            permit = self.budget.try_acquire(fallback)?;
        }
        if permit.is_none() {
            // Release the entire tail before waiting, including at capacity one.
            // Status queries publish this durable full checkpoint after a failure.
            if !progress.buffer.bytes.is_empty() {
                let length = progress.buffer.bytes.len();
                self.flush_upload(progress, length).await?;
            }
            permit = Some(self.budget.acquire(fallback).await?);
        }
        Ok(permit)
    }

    async fn publish_full_prefix(
        &self,
        session: Digest,
        digest: Digest,
        prefix: BlobStream,
    ) -> Result<QueryWriteStatusResponse, Status> {
        let _slot = self
            .uploads
            .slots
            .acquire()
            .await
            .map_err(|_| Status::unavailable("upload service is shutting down"))?;
        let bound = upload_chunk_size_nz(&self.budget);
        let reservation = u64::try_from(bound.get())
            .map_err(|_| Status::out_of_range("upload chunk size overflow"))?;
        let work_permit = self.budget.acquire(reservation).await?;
        let result = self
            .store
            .write(
                digest,
                BlobStream {
                    size: digest.size(),
                    chunks: replay_upload(Some(prefix), UploadBuffer::default(), Some(work_permit)),
                },
            )
            .await;
        if let Err(error) = result {
            let status = map_port_error(&error);
            if matches!(
                status.code(),
                tonic::Code::InvalidArgument | tonic::Code::DataLoss
            ) {
                self.sessions
                    .remove_if_unchanged(session, digest.size())
                    .await
                    .map_err(|error| map_port_error(&error))?;
            } else if let Some(complete) = self.committed_status(digest).await? {
                return Ok(complete);
            }
            return Err(status);
        }
        self.sessions
            .remove(session)
            .await
            .map_err(|error| map_port_error(&error))?;
        Ok(QueryWriteStatusResponse {
            committed_size: i64::try_from(digest.size())
                .map_err(|_| Status::out_of_range("upload offset overflow"))?,
            complete: true,
        })
    }

    /// Stores a blob whose whole wire form is in `first`, with one write to the store and no
    /// session: nothing is staged, so there is nothing to resume, find or remove. A resumable
    /// upload of the same name that is already staged is left to expire with its session.
    async fn direct_upload(
        &self,
        first: WriteRequest,
        stream: &mut Streaming<WriteRequest>,
        key: &UploadKey,
        session: Digest,
    ) -> Result<WriteResponse, Status> {
        let mut progress = UploadProgress {
            session,
            decoded_offset: 0,
            staged_offset: 0,
            session_touched: false,
            buffer: UploadBuffer::default(),
            initial_offset: 0,
            wire_offset: 0,
            decoder: upload_decoder(key.compression, key.digest.size(), &self.budget)
                .map_err(|error| map_port_error(&error))?,
            decoder_permit: None,
            decoder_work_permit: None,
        };
        let wire_len = first.data.len();
        let data = first.data;
        let result = async {
            self.reserve_largest_frame(&mut progress, &data, key.digest.size())
                .await?;
            tokio::time::timeout(self.idle_final_timeout, upload_eof(stream))
                .await
                .map_err(|_| stalled_upload_eof())??;
            // Every upload takes its in-flight budget before the store takes any buffer budget of
            // its own, and holds it while the store writes, so the two never wait for each other.
            // A decoder holds the budget of its largest frame by now, so it never asks for more
            // while the store holds buffers. Bytes served as they are need one chunk.
            let slice_permit = if progress.decoder.is_none() {
                let bytes = data.len().min(stage_chunk_size(&self.budget));
                Some(
                    self.budget
                        .acquire(u64::try_from(bytes).unwrap_or(u64::MAX))
                        .await?,
                )
            } else {
                None
            };
            let body = direct_upload_body(
                data,
                key.digest.size(),
                progress.decoder.take(),
                progress.decoder_permit.take(),
                progress.decoder_work_permit.take(),
                slice_permit,
                &self.budget,
            );
            self.store
                .write(key.digest, body)
                .await
                .map_err(|error| map_port_error(&error))
        }
        .await;
        result?;
        Ok(WriteResponse {
            committed_size: i64::try_from(wire_len)
                .map_err(|_| Status::out_of_range("chunk length overflow"))?,
        })
    }

    async fn next_upload_message(
        &self,
        progress: &mut UploadProgress,
        digest: Digest,
        stream: &mut Streaming<WriteRequest>,
        stall_deadline: &mut Option<tokio::time::Instant>,
    ) -> Result<Option<WriteRequest>, Status> {
        loop {
            if progress.buffer.bytes.is_empty() {
                *stall_deadline = None;
                return stream.message().await;
            }
            let deadline = *stall_deadline
                .get_or_insert_with(|| tokio::time::Instant::now() + self.idle_final_timeout);
            let flushable = progress
                .buffer
                .flushable_len(progress.decoded_offset == digest.size());
            let flush_deadline = tokio::time::Instant::now() + self.idle_stage_flush;
            let wait_until = if flushable > 0 {
                flush_deadline.min(deadline)
            } else {
                deadline
            };
            if let Ok(message) = tokio::time::timeout_at(wait_until, stream.message()).await {
                return message;
            }
            if flushable > 0 && flush_deadline < deadline {
                self.flush_upload(progress, flushable).await?;
                *stall_deadline = if progress.buffer.bytes.is_empty() {
                    None
                } else {
                    Some(tokio::time::Instant::now() + self.idle_final_timeout)
                };
                continue;
            }
            if flushable > 0 {
                self.flush_upload(progress, flushable).await?;
            }
            drop(std::mem::take(&mut progress.buffer));
            return Err(Status::aborted(
                "upload stalled before finish_write; query status and retry",
            ));
        }
    }

    async fn accept_upload_message(
        &self,
        progress: &mut UploadProgress,
        message: WriteRequest,
        expected_name: &str,
        digest: Digest,
    ) -> Result<(), Status> {
        if !message.resource_name.is_empty() && message.resource_name != expected_name {
            return Err(Status::invalid_argument(
                "ByteStream.Write resource_name changed mid-stream",
            ));
        }
        if message.write_offset != progress.wire_offset {
            return Err(Status::invalid_argument("ByteStream.Write offset mismatch"));
        }
        progress.wire_offset = progress
            .wire_offset
            .checked_add(
                i64::try_from(message.data.len())
                    .map_err(|_| Status::out_of_range("chunk length overflow"))?,
            )
            .ok_or_else(|| Status::out_of_range("upload offset overflow"))?;
        self.stage_request(progress, message.data, digest).await
    }

    async fn finish_upload_stream(
        &self,
        progress: &mut UploadProgress,
        digest: Digest,
        stream: &mut Streaming<WriteRequest>,
        stall_deadline: Option<tokio::time::Instant>,
    ) -> Result<(), Status> {
        let deadline = tokio::time::Instant::now() + self.idle_final_timeout;
        let deadline = stall_deadline.map_or(deadline, |stall| stall.min(deadline));
        if let Ok(result) = tokio::time::timeout_at(deadline, upload_eof(stream)).await {
            result?;
            return self.finish_upload(progress, digest).await;
        }
        let flushable = progress
            .buffer
            .flushable_len(progress.decoded_offset == digest.size());
        if flushable > 0 {
            self.flush_upload(progress, flushable).await?;
        }
        drop(std::mem::take(&mut progress.buffer));
        Err(stalled_upload_eof())
    }

    async fn drive_upload_stream(
        &self,
        first: WriteRequest,
        stream: &mut Streaming<WriteRequest>,
        key: &UploadKey,
        session: Digest,
    ) -> Result<WriteResponse, Status> {
        if is_direct(&first) {
            return self.direct_upload(first, stream, key, session).await;
        }
        let expected_name = first.resource_name.clone();
        let mut progress = self
            .upload_progress(session, key, first.write_offset)
            .await?;
        let mut current = Some(first);
        let mut stall_deadline = None;
        loop {
            let msg = if let Some(msg) = current.take() {
                Some(msg)
            } else {
                self.next_upload_message(&mut progress, key.digest, stream, &mut stall_deadline)
                    .await?
            };
            let Some(msg) = msg else {
                let length = progress
                    .buffer
                    .flushable_len(progress.decoded_offset == key.digest.size());
                if length > 0 {
                    self.flush_upload(&mut progress, length).await?;
                }
                drop(std::mem::take(&mut progress.buffer));
                if let Some(response) = self.completed_write(key).await? {
                    return Ok(response);
                }
                return Ok(WriteResponse {
                    committed_size: i64::try_from(progress.staged_offset)
                        .map_err(|_| Status::out_of_range("upload offset overflow"))?,
                });
            };
            let finish_write = msg.finish_write;
            let result = async {
                let previous_offset = progress.decoded_offset;
                let previous_staged = progress.staged_offset;
                self.accept_upload_message(&mut progress, msg, &expected_name, key.digest)
                    .await?;
                if progress.buffer.bytes.is_empty() {
                    stall_deadline = None;
                } else if progress.decoded_offset > previous_offset
                    || progress.staged_offset > previous_staged
                    || stall_deadline.is_none()
                {
                    stall_deadline = Some(tokio::time::Instant::now() + self.idle_final_timeout);
                }
                if finish_write {
                    self.finish_upload_stream(&mut progress, key.digest, stream, stall_deadline)
                        .await?;
                }
                Ok(())
            }
            .await;
            self.discard_invalid(&progress, result).await?;
            if finish_write {
                return Ok(WriteResponse {
                    committed_size: progress.wire_offset,
                });
            }
        }
    }

    async fn discard_invalid(
        &self,
        progress: &UploadProgress,
        result: Result<(), Status>,
    ) -> Result<(), Status> {
        if !matches!(&result, Err(error) if matches!(error.code(), tonic::Code::InvalidArgument | tonic::Code::DataLoss))
        {
            return result;
        }
        if progress.session_touched {
            self.sessions
                .remove_if_unchanged(progress.session, progress.staged_offset)
                .await
                .map_err(|error| map_port_error(&error))?;
        }
        result
    }

    /// The response of a write whose blob the store holds, found with a request to the store when
    /// its cache does not know.
    async fn completed_write(&self, key: &UploadKey) -> Result<Option<WriteResponse>, Status> {
        if self.committed_status(key.digest).await?.is_none() {
            return Ok(None);
        }
        complete_write(key).map(Some)
    }

    /// The response of a write whose blob the store knows it holds without any request.
    fn known_write(&self, key: &UploadKey) -> Result<Option<WriteResponse>, Status> {
        if !self.store.knows_present(&key.digest) {
            return Ok(None);
        }
        complete_write(key).map(Some)
    }
}

fn complete_write(key: &UploadKey) -> Result<WriteResponse, Status> {
    Ok(WriteResponse {
        committed_size: match key.compression {
            Compression::Identity => i64::try_from(key.digest.size())
                .map_err(|_| Status::out_of_range("blob size exceeds upload offset range"))?,
            Compression::Zstd => -1,
        },
    })
}

/// Whether the whole upload is in its first message, which then needs no resumption.
fn is_direct(first: &WriteRequest) -> bool {
    first.write_offset == 0 && first.finish_write
}

#[derive(Default)]
struct UploadBuffer {
    bytes: BytesMut,
    permit: Option<BlobPermit>,
}

impl UploadBuffer {
    fn reserved(&self) -> usize {
        self.permit.as_ref().map_or(0, |permit| {
            usize::try_from(permit.bytes()).unwrap_or(usize::MAX)
        })
    }

    fn add_permit(&mut self, permit: BlobPermit) {
        if let Some(held) = &mut self.permit {
            held.merge(permit);
        } else {
            self.permit = Some(permit);
        }
    }

    fn grow_to(&mut self, target_cap: usize) {
        if self.bytes.capacity() >= target_cap {
            return;
        }
        if self.bytes.is_empty() {
            self.bytes = BytesMut::with_capacity(target_cap);
        } else if target_cap < 8 {
            let mut next = BytesMut::with_capacity(target_cap);
            next.extend_from_slice(&self.bytes);
            self.bytes = next;
        } else {
            self.bytes.reserve(target_cap - self.bytes.len());
        }
    }

    fn shrink_to_capacity(&mut self) {
        self.shrink_above(0);
    }

    fn shrink_above(&mut self, floor: usize) {
        let cap = u64::try_from(self.bytes.capacity().saturating_sub(floor)).unwrap_or(u64::MAX);
        if let Some(permit) = &mut self.permit {
            permit.shrink(cap);
            if permit.bytes() == 0 {
                self.permit = None;
            }
        }
    }

    fn flushable_len(&self, complete: bool) -> usize {
        if complete {
            self.bytes.len().saturating_sub(1)
        } else {
            self.bytes.len()
        }
    }
}

fn floor_power_of_two(value: usize) -> usize {
    if value <= 1 {
        1
    } else {
        1_usize << value.ilog2()
    }
}

fn replay_chunk_size(budget: &InflightBlobBudget) -> usize {
    usize::try_from(budget.capacity())
        .unwrap_or(usize::MAX)
        .min(STAGE_CHUNK_BYTES)
}

async fn upload_eof(stream: &mut Streaming<WriteRequest>) -> Result<(), Status> {
    if stream.message().await?.is_some() {
        return Err(Status::invalid_argument(
            "received WriteRequest after finish_write",
        ));
    }
    Ok(())
}

fn stalled_upload_eof() -> Status {
    Status::aborted("upload stalled waiting for end of stream; query status and retry")
}

fn upload_chunk_size_nz(budget: &InflightBlobBudget) -> NonZeroUsize {
    NonZeroUsize::new(upload_chunk_size(budget)).unwrap_or(NonZeroUsize::MIN)
}

fn upload_chunk_size(budget: &InflightBlobBudget) -> usize {
    usize::try_from(budget.capacity())
        .unwrap_or(usize::MAX)
        .min(gang_cas::STREAM_CHUNK_BYTES)
}

fn stage_target(budget: &InflightBlobBudget) -> usize {
    STAGE_CHUNK_BYTES.min(floor_power_of_two(
        usize::try_from(budget.capacity()).unwrap_or(usize::MAX),
    ))
}

fn stage_chunk_size(budget: &InflightBlobBudget) -> usize {
    upload_chunk_size(budget).min(stage_target(budget))
}

fn upload_decoder(
    compression: Compression,
    remaining: u64,
    budget: &InflightBlobBudget,
) -> Result<Option<ZstdDecoder>, PortError> {
    match compression {
        Compression::Identity => Ok(None),
        Compression::Zstd => ZstdDecoder::new(
            remaining,
            NonZeroUsize::new(stage_chunk_size(budget)).unwrap_or(NonZeroUsize::MIN),
        )
        .map(Some),
    }
}

fn merge_permit(slot: &mut Option<BlobPermit>, permit: BlobPermit) {
    if let Some(held) = slot {
        held.merge(permit);
    } else {
        *slot = Some(permit);
    }
}

struct DirectUploadState {
    data: Bytes,
    // `decoder` precedes `decoder_permit` and `decoder_work_permit` so libzstd buffers drop
    // before releasing budget bytes.
    decoder: Option<ZstdDecoder>,
    decoder_permit: Option<BlobPermit>,
    _decoder_work_permit: Option<BlobPermit>,
    decoded_offset: u64,
    /// The budget of the slices served as they are, held until the write ends.
    _slice_permit: Option<BlobPermit>,
}

impl DirectUploadState {
    /// Consumes the next frame header. The budget of every frame was reserved before the write
    /// (`reserve_largest_frame`), so this never waits for budget while the store holds buffers.
    fn prepare_next_frame(&mut self) -> Result<(), PortError> {
        let Some(decoder) = &mut self.decoder else {
            return Ok(());
        };
        if !decoder.needs_header() || self.data.is_empty() {
            return Ok(());
        }
        let (consumed, required_bytes) = match decoder.prepare_frame(&self.data)? {
            FrameBudget::NeedMore { consumed } => {
                self.data = self.data.slice(consumed..);
                return Ok(());
            }
            FrameBudget::Ready {
                consumed,
                required_bytes,
            } => (consumed, required_bytes),
        };
        self.data = self.data.slice(consumed..);
        let reserved = self.decoder_permit.as_ref().map_or(0, BlobPermit::bytes);
        if required_bytes > reserved {
            return Err(PortError::refused(Rejection::ResourceExhausted));
        }
        Ok(())
    }
}

fn direct_upload_body(
    data: Bytes,
    size: u64,
    decoder: Option<ZstdDecoder>,
    decoder_permit: Option<BlobPermit>,
    decoder_work_permit: Option<BlobPermit>,
    slice_permit: Option<BlobPermit>,
    budget: &InflightBlobBudget,
) -> BlobStream {
    let chunk_size = stage_chunk_size(budget);
    let state = DirectUploadState {
        data,
        decoder,
        decoder_permit,
        _decoder_work_permit: decoder_work_permit,
        decoded_offset: 0,
        _slice_permit: slice_permit,
    };
    let chunks = stream::try_unfold(state, move |mut state| async move {
        loop {
            state.prepare_next_frame()?;
            let remaining = size.saturating_sub(state.decoded_offset);
            let need = if state.decoder.is_some() {
                usize::try_from(remaining)
                    .unwrap_or(usize::MAX)
                    .min(chunk_size)
            } else {
                state.data.len().min(chunk_size)
            };
            let (consumed, plain, next_header) = if let Some(decoder) = &mut state.decoder {
                let (consumed, plain) = decoder.decode(&state.data)?;
                (
                    consumed,
                    Bytes::copy_from_slice(plain),
                    decoder.needs_header(),
                )
            } else {
                (need, state.data.slice(..need), false)
            };
            state.data = state.data.slice(consumed..);
            let produced = u64::try_from(plain.len()).unwrap_or(u64::MAX);
            if produced > remaining {
                return Err(PortError::refused(Rejection::DigestMismatch));
            }
            state.decoded_offset += produced;
            if !plain.is_empty() {
                return Ok(Some((plain, state)));
            }
            if state.data.is_empty() {
                if state.decoded_offset != size
                    || state
                        .decoder
                        .as_ref()
                        .is_some_and(|decoder| !decoder.frame_complete())
                {
                    return Err(PortError::refused(Rejection::DigestMismatch));
                }
                return Ok(None);
            }
            if consumed == 0 && !next_header {
                return Err(PortError::refused(Rejection::DigestMismatch));
            }
        }
    });
    BlobStream {
        size,
        chunks: Box::pin(chunks),
    }
}

fn replay_upload(
    prefix: Option<BlobStream>,
    buffer: UploadBuffer,
    work_permit: Option<BlobPermit>,
) -> BoxStream<'static, Result<Bytes, PortError>> {
    struct State {
        prefix: Option<BoxStream<'static, Result<Bytes, PortError>>>,
        pending: Bytes,
        buffer: UploadBuffer,
        work_permit: Option<BlobPermit>,
    }
    let state = State {
        prefix: prefix.map(|prefix| prefix.chunks),
        pending: Bytes::new(),
        buffer,
        work_permit,
    };
    Box::pin(stream::try_unfold(state, |mut state| async move {
        while state.pending.is_empty() {
            let Some(prefix) = &mut state.prefix else {
                break;
            };
            if let Some(bytes) = prefix.next().await {
                state.pending = bytes?;
            } else {
                state.prefix = None;
            }
        }
        if !state.pending.is_empty() {
            let capacity = state.work_permit.as_ref().map_or(0, BlobPermit::bytes);
            let capacity = usize::try_from(capacity).unwrap_or(usize::MAX);
            if capacity == 0 {
                return Err(PortError::refused(Rejection::ResourceExhausted));
            }
            let take = state
                .pending
                .len()
                .min(capacity)
                .min(gang_cas::STREAM_CHUNK_BYTES);
            let bytes = state.pending.split_to(take);
            if state.pending.is_empty() {
                state.pending = Bytes::new();
            }
            return Ok(Some((bytes, state)));
        }
        // The previously yielded prefix slice has now been consumed.
        state.work_permit = None;
        if state.buffer.bytes.is_empty() {
            // Returning `Ok(None)` drops `state` on this poll, freeing
            // `buffer.bytes` before `buffer.permit` in field order.
            return Ok(None);
        }
        let take = state.buffer.bytes.len().min(gang_cas::STREAM_CHUNK_BYTES);
        let bytes = state.buffer.bytes.split_to(take).freeze();
        if state.buffer.bytes.is_empty() {
            state.buffer.bytes = BytesMut::new();
        }
        // All tail permits stay held through consumption of the final slice.
        Ok(Some((bytes, state)))
    }))
}

fn rechunk_and_budget_stream(
    input: BoxStream<'static, Result<Bytes, PortError>>,
    chunk_size: usize,
    budget: InflightBlobBudget,
) -> BoxStream<'static, Result<ReadResponse, Status>> {
    struct State {
        input: BoxStream<'static, Result<Bytes, PortError>>,
        pending: Bytes,
        chunk_size: usize,
        budget: InflightBlobBudget,
        active_permit: Option<BlobPermit>,
        done: bool,
    }

    let state = State {
        input,
        pending: Bytes::new(),
        chunk_size: chunk_size.max(1),
        budget,
        active_permit: None,
        done: false,
    };

    Box::pin(stream::unfold(state, |mut state| async move {
        if state.done {
            return None;
        }
        // Release the previous yielded frame's permit only when the downstream consumer polls for
        // the next frame (or drops the stream).
        state.active_permit = None;

        while state.pending.is_empty() {
            match state.input.next().await {
                Some(Ok(chunk)) => {
                    if !chunk.is_empty() {
                        state.pending = chunk;
                    }
                }
                Some(Err(err)) => {
                    state.done = true;
                    return Some((Err(map_port_error(&err)), state));
                }
                None => return None,
            }
        }

        let take = state.pending.len().min(state.chunk_size);
        let frame_bytes = state.pending.split_to(take);
        let frame_len = u64::try_from(frame_bytes.len()).unwrap_or(u64::MAX);

        match state.budget.acquire(frame_len).await {
            Ok(permit) => {
                state.active_permit = Some(permit);
                Some((Ok(ReadResponse { data: frame_bytes }), state))
            }
            Err(status) => {
                state.done = true;
                Some((Err(status), state))
            }
        }
    }))
}

async fn handle_empty_digest_write(
    first: WriteRequest,
    mut stream: Streaming<WriteRequest>,
    expected_name: &str,
    compression: Compression,
) -> Result<Response<WriteResponse>, Status> {
    let mut expected_offset = 0_i64;
    let mut zstd_buf = BytesMut::new();
    let mut current = Some(first);

    loop {
        let msg = match current.take() {
            Some(msg) => msg,
            None => match stream.message().await? {
                Some(msg) => msg,
                None => {
                    return Err(Status::invalid_argument(
                        "ByteStream.Write stream ended before finish_write",
                    ));
                }
            },
        };

        if !msg.resource_name.is_empty() && msg.resource_name != expected_name {
            return Err(Status::invalid_argument(
                "ByteStream.Write resource_name mismatch",
            ));
        }
        if msg.write_offset < 0 || msg.write_offset != expected_offset {
            return Err(Status::invalid_argument(format!(
                "ByteStream.Write offset mismatch: expected {expected_offset}, got {}",
                msg.write_offset
            )));
        }

        let len_i64 = i64::try_from(msg.data.len())
            .map_err(|_| Status::invalid_argument("WriteRequest chunk size overflow"))?;
        expected_offset = expected_offset
            .checked_add(len_i64)
            .ok_or_else(|| Status::invalid_argument("write_offset overflow"))?;

        if !msg.data.is_empty() {
            match compression {
                Compression::Identity => {
                    return Err(Status::invalid_argument(
                        "non-empty payload for empty blob digest",
                    ));
                }
                Compression::Zstd => {
                    // Reject huge compressed frames claiming an empty blob before buffering.
                    if zstd_buf.len().saturating_add(msg.data.len()) > 64 * 1024 {
                        return Err(Status::invalid_argument(
                            "compressed empty blob exceeds frame limit",
                        ));
                    }
                    zstd_buf.extend_from_slice(&msg.data);
                }
            }
        }

        if msg.finish_write {
            if stream.message().await?.is_some() {
                return Err(Status::invalid_argument(
                    "received WriteRequest after finish_write",
                ));
            }
            if compression == Compression::Zstd && !zstd_buf.is_empty() {
                decompress_zstd_bounded(Digest::EMPTY, &zstd_buf)
                    .map_err(|err| map_port_error(&err))?;
            }
            return Ok(Response::new(WriteResponse {
                committed_size: expected_offset,
            }));
        }
    }
}

#[tonic::async_trait]
impl<C: ContentStore, U: UploadSessionStore> ByteStream for ByteStreamService<C, U> {
    type ReadStream = BoxStream<'static, Result<ReadResponse, Status>>;

    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        let req = request.into_inner();
        let parsed = ResourceName::parse(&req.resource_name)
            .map_err(|err| Status::invalid_argument(err.to_string()))?;
        let ResourceName::Blob {
            compression,
            digest,
            ..
        } = parsed
        else {
            return Err(Status::invalid_argument(
                "ByteStream.Read requires a blobs/ or compressed-blobs/ resource name",
            ));
        };

        if compression == Compression::Zstd && req.read_limit != 0 {
            return Err(Status::invalid_argument(
                "read_limit must be zero for compressed reads",
            ));
        }
        let offset = u64::try_from(req.read_offset)
            .map_err(|_| Status::out_of_range("read_offset cannot be negative"))?;
        let limit = u64::try_from(req.read_limit)
            .map_err(|_| Status::invalid_argument("read_limit cannot be negative"))?;

        let stream = match compression {
            Compression::Identity => {
                self.read_identity(digest, offset, NonZeroU64::new(limit))
                    .await?
            }
            Compression::Zstd => self.read_zstd(digest, offset).await?,
        };
        Ok(Response::new(stream))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let mut stream = request.into_inner();
        let Some(first) = stream.message().await? else {
            return Err(Status::invalid_argument(
                "empty ByteStream.Write request stream",
            ));
        };

        let expected_name = first.resource_name.clone();
        let parsed = ResourceName::parse(&expected_name)
            .map_err(|err| Status::invalid_argument(err.to_string()))?;
        let key = UploadKey::from_resource(&parsed)?;
        let session = Digest::from_bytes(parsed.to_string().as_bytes());

        if key.digest.is_empty() {
            return handle_empty_digest_write(first, stream, &expected_name, key.compression).await;
        }

        let _slot = self
            .uploads
            .slots
            .acquire()
            .await
            .map_err(|_| Status::unavailable("upload writers stopped"))?;
        // A resumable upload asks the store, which can mean a request. An upload that arrives
        // whole asks only what the store already knows: a blob it does not know is cheaper to
        // write than to look up.
        let finished = if is_direct(&first) {
            self.known_write(&key)?
        } else {
            self.completed_write(&key).await?
        };
        if let Some(response) = finished {
            return Ok(Response::new(response));
        }
        let result = self
            .drive_upload_stream(first, &mut stream, &key, session)
            .await;
        // Another controller can publish CAS and delete staging during any awaited operation.
        if result.is_err()
            && let Some(response) = self.completed_write(&key).await?
        {
            return Ok(Response::new(response));
        }
        result.map(Response::new)
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        let req = request.into_inner();
        let parsed = ResourceName::parse(&req.resource_name)
            .map_err(|err| Status::invalid_argument(err.to_string()))?;
        let key = UploadKey::from_resource(&parsed)?;
        let session = Digest::from_bytes(parsed.to_string().as_bytes());

        if key.digest.is_empty() {
            return Ok(Response::new(QueryWriteStatusResponse {
                committed_size: 0,
                complete: true,
            }));
        }

        if let Some(complete) = self.committed_status(key.digest).await? {
            return Ok(Response::new(complete));
        }
        if let Some(prefix) = self
            .sessions
            .load(session, upload_chunk_size_nz(&self.budget))
            .await
            .map_err(|error| map_port_error(&error))?
        {
            if prefix.size > key.digest.size() {
                return Err(Status::data_loss("upload prefix exceeds digest size"));
            }
            if prefix.size == key.digest.size() {
                return self
                    .publish_full_prefix(session, key.digest, prefix)
                    .await
                    .map(Response::new);
            }
            return Ok(Response::new(QueryWriteStatusResponse {
                committed_size: i64::try_from(prefix.size)
                    .map_err(|_| Status::out_of_range("upload offset overflow"))?,
                complete: false,
            }));
        }
        // CAS can have committed and staging disappeared after the first existence check.
        if let Some(complete) = self.committed_status(key.digest).await? {
            return Ok(Response::new(complete));
        }
        Ok(Response::new(QueryWriteStatusResponse {
            committed_size: 0,
            complete: false,
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use futures::StreamExt as _;
    use futures::stream;
    use gang_cas::{
        Compression, DEFAULT_ZSTD_LEVEL, ResourceName, compress_zstd, decompress_zstd_bounded,
    };
    use gang_reapi::google::bytestream::byte_stream_client::ByteStreamClient;
    use gang_reapi::google::bytestream::{QueryWriteStatusRequest, ReadRequest, WriteRequest};
    use gang_spi::{
        BlobStream, ByteRange, ContentStore, EngineStore, PortError, UploadAppend,
        UploadSessionStore,
    };
    use gang_testkit::{MemoryContentStore, MemoryUploadSessionStore};
    use gang_types::{Digest, NonZeroBytes};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Endpoint};
    use tonic::{Code, Status};

    use super::{ByteStreamConfig, ByteStreamService};
    use crate::reapi_cas::InflightBlobBudget;

    async fn spawn_service(
        store: Arc<MemoryContentStore>,
        budget_bytes: u64,
        read_chunk_bytes: u64,
    ) -> (Channel, InflightBlobBudget, JoinHandle<()>) {
        let budget = InflightBlobBudget::new(
            NonZeroBytes::new(gang_types::Bytes::new(budget_bytes)).expect("nonzero budget"),
        );
        let config = ByteStreamConfig {
            read_chunk: NonZeroBytes::new(gang_types::Bytes::new(read_chunk_bytes))
                .expect("nonzero chunk"),
            max_pending_uploads: NonZeroUsize::new(16).expect("16"),
        };
        let service = ByteStreamService::new(
            store,
            Arc::new(MemoryUploadSessionStore::default()),
            budget.clone(),
            config,
        );

        let (channel, handle) = serve_service(service).await;
        (channel, budget, handle)
    }

    async fn serve_service<C: ContentStore, U: UploadSessionStore>(
        service: ByteStreamService<C, U>,
    ) -> (Channel, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let incoming = TcpIncoming::from(listener);

        let handle = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(incoming)
                .await;
        });

        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .expect("endpoint")
            .connect()
            .await
            .expect("connect");

        (channel, handle)
    }

    #[derive(Debug)]
    struct BudgetedStore {
        inner: MemoryContentStore,
        budget: InflightBlobBudget,
        peak_reserved: Arc<AtomicU64>,
        decoded_chunks: Arc<AtomicU64>,
        replay_tail: AtomicU64,
    }

    impl ContentStore for BudgetedStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            self.inner.read(digest, range).await
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            let budget = self.budget.clone();
            let peak = Arc::clone(&self.peak_reserved);
            let chunks = Arc::clone(&self.decoded_chunks);
            let retained = self.replay_tail.load(Ordering::Relaxed);
            let mut first = true;
            let guarded = body.chunks.map(move |chunk| {
                if let Ok(ref bytes) = chunk {
                    let reserved = budget.capacity() - budget.available();
                    assert!(
                        reserved >= u64::try_from(bytes.len()).expect("length"),
                        "decoded bytes must retain their reservation"
                    );
                    assert!(
                        bytes.len() <= gang_cas::STREAM_CHUNK_BYTES,
                        "decoder output must stay bounded"
                    );
                    if first {
                        assert!(
                            reserved >= retained + u64::try_from(bytes.len()).expect("length"),
                            "replay working bytes and retained tail need separate reservations"
                        );
                        first = false;
                    }
                    peak.fetch_max(reserved, Ordering::Relaxed);
                    chunks.fetch_add(1, Ordering::Relaxed);
                }
                chunk
            });
            self.inner
                .write(
                    digest,
                    BlobStream {
                        size: body.size,
                        chunks: Box::pin(guarded),
                    },
                )
                .await
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    /// Records what the in-flight budget holds when a write starts and while its body is read.
    #[derive(Debug)]
    struct OrderStore {
        inner: MemoryContentStore,
        budget: InflightBlobBudget,
        at_entry: Arc<AtomicU64>,
        while_reading: Arc<AtomicU64>,
    }

    impl ContentStore for OrderStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            self.inner.read(digest, range).await
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            let held = |budget: &InflightBlobBudget| budget.capacity() - budget.available();
            self.at_entry.store(held(&self.budget), Ordering::Relaxed);
            let budget = self.budget.clone();
            let peak = Arc::clone(&self.while_reading);
            let watched = body.chunks.inspect(move |_| {
                peak.fetch_max(held(&budget), Ordering::Relaxed);
            });
            self.inner
                .write(
                    digest,
                    BlobStream {
                        size: body.size,
                        chunks: Box::pin(watched),
                    },
                )
                .await
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    /// A store that takes budget of its own while it reads the body, as the S3 store takes upload
    /// buffers, must find the in-flight budget already taken: a body that acquired in-flight
    /// budget while the store held its own would wait for stores that wait for it.
    #[tokio::test]
    async fn a_direct_upload_holds_its_inflight_budget_before_the_store_writes() {
        let budget = InflightBlobBudget::new(NonZeroBytes::mib(8));
        let store = Arc::new(OrderStore {
            inner: MemoryContentStore::new(),
            budget: budget.clone(),
            at_entry: Arc::new(AtomicU64::new(0)),
            while_reading: Arc::new(AtomicU64::new(0)),
        });
        let service = ByteStreamService::with_defaults(
            Arc::clone(&store),
            Arc::new(MemoryUploadSessionStore::default()),
            budget.clone(),
        );
        let (channel, handle) = serve_service(service).await;
        let payload = Bytes::from(vec![9_u8; 512 * 1024]);
        let digest = Digest::from_bytes(&payload);
        tokio::time::timeout(Duration::from_secs(10), async {
            ByteStreamClient::new(channel)
                .write(futures::stream::iter([WriteRequest {
                    resource_name: ResourceName::upload(
                        "",
                        "ordered",
                        Compression::Identity,
                        digest,
                    )
                    .expect("name")
                    .to_string(),
                    write_offset: 0,
                    finish_write: true,
                    data: payload.clone(),
                }]))
                .await
                .expect("direct upload");
        })
        .await
        .expect("upload deadline");

        let at_entry = store.at_entry.load(Ordering::Relaxed);
        assert!(
            at_entry > 0,
            "the store must find the in-flight budget held"
        );
        assert_eq!(
            store.while_reading.load(Ordering::Relaxed),
            at_entry,
            "reading the body must not take more in-flight budget"
        );
        assert_eq!(store.inner.get_bytes(digest), Some(payload));
        assert_eq!(budget.available(), budget.capacity());
        handle.abort();
    }

    /// A store that, like the S3 store, holds a share of a budget of its own while it reads the
    /// body: one at a time, so any upload that waits for in-flight budget while inside the store
    /// blocks every other upload at the store's door.
    #[derive(Debug)]
    struct BufferedStore {
        inner: MemoryContentStore,
        buffers: Arc<tokio::sync::Semaphore>,
    }

    impl ContentStore for BufferedStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            self.inner.read(digest, range).await
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            let _buffers = self.buffers.acquire().await.map_err(PortError::backend)?;
            self.inner.write(digest, body).await
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    /// One budget order everywhere: in-flight budget, then the store's buffers. Uploads whose
    /// second frame needs more decoder budget than their first, next to plain uploads, under a
    /// budget that fits one such frame at a time and a store that serves one write at a time, must
    /// all finish. A decoder that asked for the second frame's budget while inside the store would
    /// wait for budget that other uploads hold while they wait for the store.
    #[tokio::test]
    async fn multi_frame_and_plain_uploads_share_a_tight_budget_without_deadlock() {
        let small = Bytes::from(vec![1_u8; 100]);
        let large = Bytes::from(vec![2_u8; 512 * 1024]);
        let frames = [&small, &large]
            .map(|plain| compress_zstd(plain, DEFAULT_ZSTD_LEVEL).expect("compress frame"));
        let mut probe = gang_cas::ZstdDecoder::new(
            (small.len() + large.len()) as u64,
            NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1),
        )
        .expect("probe decoder");
        let gang_cas::FrameBudget::Ready {
            required_bytes: large_frame,
            ..
        } = probe.prepare_frame(&frames[1]).expect("frame header")
        else {
            panic!("a complete frame header yields its budget");
        };
        let budget = InflightBlobBudget::new(
            NonZeroBytes::new(gang_types::Bytes::new(large_frame + 64 * 1024)).expect("budget"),
        );
        let store = Arc::new(BufferedStore {
            inner: MemoryContentStore::new(),
            buffers: Arc::new(tokio::sync::Semaphore::new(1)),
        });
        let service = ByteStreamService::with_defaults(
            Arc::clone(&store),
            Arc::new(MemoryUploadSessionStore::default()),
            budget.clone(),
        );
        let (channel, handle) = serve_service(service).await;

        let upload = |id: String, plain: Bytes, compression: Compression, wire: Bytes| {
            let channel = channel.clone();
            async move {
                let digest = Digest::from_bytes(&plain);
                ByteStreamClient::new(channel)
                    .write(futures::stream::iter([WriteRequest {
                        resource_name: ResourceName::upload("", &id, compression, digest)
                            .expect("name")
                            .to_string(),
                        write_offset: 0,
                        finish_write: true,
                        data: wire,
                    }]))
                    .await
                    .expect("upload");
                (digest, plain)
            }
        };
        let mut uploads = Vec::new();
        for index in 0..6_u8 {
            let mut plain = vec![index; 100];
            plain.extend(vec![index.wrapping_add(100); 512 * 1024]);
            let mut wire = compress_zstd(&plain[..100], DEFAULT_ZSTD_LEVEL)
                .expect("first frame")
                .to_vec();
            wire.extend_from_slice(
                &compress_zstd(&plain[100..], DEFAULT_ZSTD_LEVEL).expect("second frame"),
            );
            uploads.push(upload(
                format!("frames-{index}"),
                Bytes::from(plain),
                Compression::Zstd,
                Bytes::from(wire),
            ));
        }
        for index in 0..3_u8 {
            let plain = Bytes::from(vec![index.wrapping_add(200); 256 * 1024]);
            uploads.push(upload(
                format!("plain-{index}"),
                plain.clone(),
                Compression::Identity,
                plain,
            ));
        }
        let stored =
            tokio::time::timeout(Duration::from_secs(30), futures::future::join_all(uploads))
                .await
                .expect("uploads deadlocked: budgets are taken in different orders");
        for (digest, plain) in stored {
            assert_eq!(store.inner.get_bytes(digest), Some(plain));
        }
        assert_eq!(budget.available(), budget.capacity());
        handle.abort();
    }

    #[tokio::test]
    async fn concurrent_compressed_writes_account_for_expansion() {
        let sample = Bytes::from(vec![41; 512 * 1024]);
        let sample_wire = compress_zstd(&sample, DEFAULT_ZSTD_LEVEL).expect("compress sample");
        let mut probe = gang_cas::ZstdDecoder::new(
            sample.len() as u64,
            NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1),
        )
        .expect("probe decoder");
        let gang_cas::FrameBudget::Ready {
            required_bytes: decoder_bytes,
            ..
        } = probe.prepare_frame(&sample_wire).expect("frame header")
        else {
            panic!("complete frame must yield decoder budget");
        };
        let budget = InflightBlobBudget::new(
            NonZeroBytes::new(gang_types::Bytes::new(decoder_bytes + 64 * 1024)).expect("budget"),
        );
        let store = Arc::new(BudgetedStore {
            inner: MemoryContentStore::new(),
            budget: budget.clone(),
            peak_reserved: Arc::new(AtomicU64::new(0)),
            decoded_chunks: Arc::new(AtomicU64::new(0)),
            replay_tail: AtomicU64::new(0),
        });
        let service = ByteStreamService::with_defaults(
            Arc::clone(&store),
            Arc::new(MemoryUploadSessionStore::default()),
            budget.clone(),
        );
        let (channel, handle) = serve_service(service).await;
        let upload = |id: &'static str, value: u8| {
            let channel = channel.clone();
            async move {
                let payload = Bytes::from(vec![value; 512 * 1024]);
                let digest = Digest::from_bytes(&payload);
                let compressed = compress_zstd(&payload, DEFAULT_ZSTD_LEVEL).expect("compress");
                let mut client = ByteStreamClient::new(channel);
                let result = client
                    .write(futures::stream::iter([WriteRequest {
                        resource_name: ResourceName::upload("", id, Compression::Zstd, digest)
                            .expect("name")
                            .to_string(),
                        write_offset: 0,
                        finish_write: true,
                        data: compressed.clone(),
                    }]))
                    .await
                    .expect("compressed write")
                    .into_inner();
                assert_eq!(
                    result.committed_size,
                    i64::try_from(compressed.len()).expect("wire size")
                );
                (digest, payload)
            }
        };
        let (first, second) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(upload("first", 41), upload("second", 42))
        })
        .await
        .expect("concurrent uploads must not deadlock");
        assert_eq!(store.inner.get_bytes(first.0), Some(first.1));
        assert_eq!(store.inner.get_bytes(second.0), Some(second.1));
        assert_eq!(
            store.peak_reserved.load(Ordering::Relaxed),
            budget.capacity()
        );
        assert!(store.decoded_chunks.load(Ordering::Relaxed) >= 16);
        assert_eq!(budget.available(), budget.capacity());
        handle.abort();
    }

    #[tokio::test]
    async fn empty_compressed_upload_rejects_oversized_frame() {
        let store = Arc::new(MemoryContentStore::new());
        let (channel, budget, handle) = spawn_service(store, 1024, 64).await;
        let mut client = ByteStreamClient::new(channel);
        let name = ResourceName::upload("", "empty-large", Compression::Zstd, Digest::EMPTY)
            .expect("name")
            .to_string();
        let error = client
            .write(futures::stream::iter(vec![WriteRequest {
                resource_name: name,
                write_offset: 0,
                finish_write: true,
                data: Bytes::from(vec![0; 64 * 1024 + 1]),
            }]))
            .await
            .expect_err("oversized compressed empty blob");
        assert_eq!(error.code(), Code::InvalidArgument);
        assert_eq!(budget.available(), budget.capacity());
        handle.abort();
    }

    #[tokio::test]
    async fn read_raw_zstd_ranges_and_empty_digest() {
        let store = Arc::new(MemoryContentStore::new());
        let payload = Bytes::from(b"0123456789abcdefghijklmnopqrstuvwxyz".repeat(10));
        let digest = store.insert(payload.clone());
        let (channel, budget, handle) = spawn_service(Arc::clone(&store), 4096, 32).await;
        let mut client = ByteStreamClient::new(channel);

        // Full raw read arrives in <= 32-byte frames.
        let mut stream = client
            .read(ReadRequest {
                resource_name: ResourceName::blob("", Compression::Identity, digest)
                    .expect("name")
                    .to_string(),
                read_offset: 0,
                read_limit: 0,
            })
            .await
            .expect("read")
            .into_inner();
        let mut collected = Vec::new();
        let mut frames = 0_usize;
        while let Some(frame) = stream.message().await.expect("frame") {
            assert!(frame.data.len() <= 32);
            collected.extend_from_slice(&frame.data);
            frames += 1;
        }
        assert!(frames > 1);
        assert_eq!(Bytes::from(collected), payload);

        // Offset + limit slice.
        let mut sliced = client
            .read(ReadRequest {
                resource_name: ResourceName::blob("inst", Compression::Identity, digest)
                    .expect("name")
                    .to_string(),
                read_offset: 10,
                read_limit: 16,
            })
            .await
            .expect("sliced read")
            .into_inner();
        let mut slice_buf = Vec::new();
        while let Some(frame) = sliced.message().await.expect("frame") {
            slice_buf.extend_from_slice(&frame.data);
        }
        assert_eq!(Bytes::from(slice_buf), payload.slice(10..26));

        // offset == size -> empty stream.
        let mut at_end = client
            .read(ReadRequest {
                resource_name: ResourceName::blob("", Compression::Identity, digest)
                    .expect("name")
                    .to_string(),
                read_offset: i64::try_from(payload.len()).expect("len"),
                read_limit: 0,
            })
            .await
            .expect("at end")
            .into_inner();
        assert!(at_end.message().await.expect("eof").is_none());

        // offset > size -> OUT_OF_RANGE.
        let oob = client
            .read(ReadRequest {
                resource_name: ResourceName::blob("", Compression::Identity, digest)
                    .expect("name")
                    .to_string(),
                read_offset: i64::try_from(payload.len() + 1).expect("len"),
                read_limit: 0,
            })
            .await
            .expect_err("oob");
        assert_eq!(oob.code(), Code::OutOfRange);

        // ZSTD compressed read round-trips cleanly.
        let mut zstd_stream = client
            .read(ReadRequest {
                resource_name: ResourceName::blob("", Compression::Zstd, digest)
                    .expect("name")
                    .to_string(),
                read_offset: 0,
                read_limit: 0,
            })
            .await
            .expect("zstd read")
            .into_inner();
        let mut compressed = Vec::new();
        while let Some(frame) = zstd_stream.message().await.expect("frame") {
            compressed.extend_from_slice(&frame.data);
        }
        let decoded = decompress_zstd_bounded(digest, &compressed).expect("decompress read stream");
        assert_eq!(decoded, payload);

        // Digest::EMPTY short-circuits without hitting store.
        store.reset_calls();
        let mut empty_stream = client
            .read(ReadRequest {
                resource_name: ResourceName::blob("", Compression::Identity, Digest::EMPTY)
                    .expect("name")
                    .to_string(),
                read_offset: 0,
                read_limit: 0,
            })
            .await
            .expect("empty read")
            .into_inner();
        assert!(empty_stream.message().await.expect("eof").is_none());
        assert_eq!(store.read_calls(), 0);
        assert_eq!(budget.available(), budget.capacity());

        handle.abort();
    }

    #[tokio::test]
    async fn compressed_read_offsets_are_uncompressed() {
        let store = Arc::new(MemoryContentStore::new());
        let payload = Bytes::from(b"0123456789abcdefghijklmnopqrstuvwxyz".repeat(4096));
        let digest = store.insert(payload.clone());
        let (channel, _, handle) = spawn_service(store, 65536, 65536).await;
        let mut client = ByteStreamClient::new(channel);

        for offset in [0, 17, 65536, payload.len() - 1, payload.len()] {
            let wire = collect_compressed_read(&mut client, compressed_read(digest, offset, 0))
                .await
                .unwrap_or_else(|error| panic!("read at {offset}: {error}"));
            let suffix = &payload[offset..];
            let decoded = decompress_zstd_bounded(Digest::from_bytes(suffix), &wire)
                .unwrap_or_else(|error| panic!("decode fresh frame at {offset}: {error}"));
            assert_eq!(&decoded[..], suffix, "uncompressed offset {offset}");
        }

        handle.abort();
    }

    #[tokio::test]
    async fn compressed_read_rejects_limits_and_offsets_past_end() {
        let store = Arc::new(MemoryContentStore::new());
        let digest = store.insert(Bytes::from_static(b"this is a compressed read"));
        let (channel, _, handle) = spawn_service(store, 65536, 65536).await;
        let mut client = ByteStreamClient::new(channel);

        for digest in [digest, Digest::EMPTY] {
            for limit in [10, -1] {
                let error = collect_compressed_read(&mut client, compressed_read(digest, 0, limit))
                    .await
                    .expect_err("compressed reads must reject nonzero limits");
                assert_eq!(
                    error.code(),
                    Code::InvalidArgument,
                    "{digest}, limit {limit}"
                );
            }
            let size = usize::try_from(digest.size()).expect("size");
            let error = collect_compressed_read(&mut client, compressed_read(digest, size + 1, 0))
                .await
                .expect_err("compressed reads must reject offsets beyond decoded size");
            assert_eq!(error.code(), Code::OutOfRange, "{digest}");
        }

        let wire = collect_compressed_read(&mut client, compressed_read(Digest::EMPTY, 0, 0))
            .await
            .expect("read empty blob");
        assert!(
            decompress_zstd_bounded(Digest::EMPTY, &wire)
                .expect("decode empty frame")
                .is_empty()
        );

        handle.abort();
    }

    #[tokio::test]
    async fn compressed_read_resumes_multiple_times() {
        let store = Arc::new(MemoryContentStore::new());
        let payload = Bytes::from_static(
            b"This is a test message that should survive multiple interrupted and resumed downloads",
        );
        let digest = store.insert(payload.clone());
        let (channel, _, handle) = spawn_service(store, 65536, 65536).await;
        let mut client = ByteStreamClient::new(channel);

        let mut downloaded = Vec::new();
        for offsets in [0, 13, 47, payload.len()].windows(2) {
            let offset = offsets[0];
            let wire = collect_compressed_read(&mut client, compressed_read(digest, offset, 0))
                .await
                .expect("read compressed suffix");
            let decoded = zstd::stream::decode_all(&wire[..]).expect("decode fresh frame");
            let consumed = offsets[1] - offset;
            assert!(decoded.len() >= consumed);
            downloaded.extend_from_slice(&decoded[..consumed]);
        }
        assert_eq!(downloaded.len(), payload.len());
        assert_eq!(Digest::from_bytes(&downloaded), digest);
        assert_eq!(&downloaded[..], &payload[..]);

        handle.abort();
    }

    #[tokio::test]
    async fn interrupted_compressed_read_resumes_over_grpc() {
        let store = Arc::new(MemoryContentStore::new());
        let payload = Bytes::from(b"0123456789abcdefghijklmnopqrstuvwxyz".repeat(16 * 1024));
        let digest = store.insert(payload.clone());
        let (channel, _, handle) = spawn_service(store, 65536, 64).await;
        let mut client = ByteStreamClient::new(channel);

        let mut first = client
            .read(compressed_read(digest, 0, 0))
            .await
            .expect("initial read")
            .into_inner();
        let mut decoder = zstd::stream::write::Decoder::new(Vec::new()).expect("initial decoder");
        while decoder.get_ref().is_empty() {
            let frame = first.message().await.expect("frame").expect("progress");
            decoder.write_all(&frame.data).expect("decode prefix");
        }
        drop(first);
        let mut downloaded = decoder.into_inner();
        let offset = downloaded.len();
        assert!(offset < payload.len(), "the first attempt must be partial");
        assert_eq!(&downloaded[..], &payload[..offset]);

        let wire = collect_compressed_read(&mut client, compressed_read(digest, offset, 0))
            .await
            .expect("resume at the number of decoded bytes");
        downloaded.extend(zstd::stream::decode_all(&wire[..]).expect("decode resumed frame"));
        assert_eq!(&downloaded[..], &payload[..]);

        handle.abort();
    }

    fn compressed_read(digest: Digest, offset: usize, limit: i64) -> ReadRequest {
        ReadRequest {
            resource_name: ResourceName::blob("", Compression::Zstd, digest)
                .expect("name")
                .to_string(),
            read_offset: i64::try_from(offset).expect("offset"),
            read_limit: limit,
        }
    }

    async fn collect_compressed_read(
        client: &mut ByteStreamClient<Channel>,
        request: ReadRequest,
    ) -> Result<Vec<u8>, Status> {
        let mut stream = client.read(request).await?.into_inner();
        let mut compressed = Vec::new();
        while let Some(frame) = stream.message().await? {
            compressed.extend_from_slice(&frame.data);
        }
        Ok(compressed)
    }

    #[tokio::test]
    async fn write_raw_zstd_resumable_and_rejects_bomb_and_bad_offsets() {
        let store = Arc::new(MemoryContentStore::new());
        let (channel, _budget, handle) = spawn_service(Arc::clone(&store), 4096, 64).await;
        let mut client = ByteStreamClient::new(channel);

        // 1. Unknown upload starts at zero; non-upload names remain invalid.
        let payload = Bytes::from_static(b"hello-resumable-bytestream-payload");
        let digest = Digest::from_bytes(&payload);
        let upload_name = ResourceName::upload("team", "u-1", Compression::Identity, digest)
            .expect("name")
            .to_string();
        let missing_status = client
            .query_write_status(QueryWriteStatusRequest {
                resource_name: upload_name.clone(),
            })
            .await
            .expect("unknown upload")
            .into_inner();
        assert_eq!(missing_status.committed_size, 0);
        assert!(!missing_status.complete);
        let invalid = client
            .query_write_status(QueryWriteStatusRequest {
                resource_name: ResourceName::blob("team", Compression::Identity, digest)
                    .expect("name")
                    .to_string(),
            })
            .await
            .expect_err("blob is not an upload");
        assert_eq!(invalid.code(), Code::InvalidArgument);

        // 2. Partial write (finish_write = false) -> QueryWriteStatus -> Resume -> Complete.
        let part1 = payload.slice(..12);
        let part2 = payload.slice(12..);
        let partial_resp = client
            .write(futures::stream::iter(vec![WriteRequest {
                resource_name: upload_name.clone(),
                write_offset: 0,
                finish_write: false,
                data: part1.clone(),
            }]))
            .await
            .expect("partial write")
            .into_inner();
        assert_eq!(partial_resp.committed_size, 12);
        assert!(!store.contains(digest), "not visible before finish_write");

        let status = client
            .query_write_status(QueryWriteStatusRequest {
                resource_name: upload_name.clone(),
            })
            .await
            .expect("query status")
            .into_inner();
        assert_eq!(status.committed_size, 12);
        assert!(!status.complete);

        // Resume ahead of the committed prefix -> INVALID_ARGUMENT.
        let bad_resume = client
            .write(futures::stream::iter(vec![WriteRequest {
                resource_name: upload_name.clone(),
                write_offset: 13,
                finish_write: true,
                data: part2.clone(),
            }]))
            .await
            .expect_err("wrong resume offset");
        assert_eq!(bad_resume.code(), Code::InvalidArgument);

        // Valid resume finishes the blob.
        let final_resp = client
            .write(futures::stream::iter(vec![WriteRequest {
                resource_name: upload_name.clone(),
                write_offset: 12,
                finish_write: true,
                data: part2,
            }]))
            .await
            .expect("resumed write")
            .into_inner();
        assert_eq!(
            final_resp.committed_size,
            i64::try_from(payload.len()).expect("len")
        );
        assert_eq!(store.get_bytes(digest), Some(payload.clone()));

        // QueryWriteStatus on finalized blob already in CAS returns complete = true.
        let done_status = client
            .query_write_status(QueryWriteStatusRequest {
                resource_name: ResourceName::upload(
                    "team",
                    "another-id",
                    Compression::Identity,
                    digest,
                )
                .expect("name")
                .to_string(),
            })
            .await
            .expect("complete status")
            .into_inner();
        assert!(done_status.complete);
        assert_eq!(
            done_status.committed_size,
            i64::try_from(payload.len()).expect("len")
        );

        handle.abort();
    }

    fn upload_bytes(compression: Compression, bytes: Bytes) -> Bytes {
        match compression {
            Compression::Identity => bytes,
            Compression::Zstd => compress_zstd(&bytes, DEFAULT_ZSTD_LEVEL).expect("compress"),
        }
    }

    async fn check_resume_offsets(compression: Compression) {
        let store = Arc::new(MemoryContentStore::new());
        let budget_bytes = match compression {
            Compression::Identity => 4096,
            Compression::Zstd => 256 * 1024,
        };
        let (channel, _budget, handle) = spawn_service(Arc::clone(&store), budget_bytes, 64).await;
        let mut client = ByteStreamClient::new(channel);
        let payload = Bytes::from_static(b"hello-resumable-bytestream-payload");
        let digest = Digest::from_bytes(&payload);
        let name = ResourceName::upload("team", "offset-retry", compression, digest)
            .expect("name")
            .to_string();
        client
            .write(futures::stream::iter([WriteRequest {
                resource_name: name.clone(),
                write_offset: 0,
                finish_write: false,
                data: upload_bytes(compression, payload.slice(..5)),
            }]))
            .await
            .expect("seed prefix");
        let stale = client
            .query_write_status(QueryWriteStatusRequest {
                resource_name: name.clone(),
            })
            .await
            .expect("query before draining writer advances")
            .into_inner();
        assert_eq!(stale.committed_size, 5);
        client
            .write(futures::stream::iter([WriteRequest {
                resource_name: name.clone(),
                write_offset: stale.committed_size,
                finish_write: false,
                data: upload_bytes(compression, payload.slice(5..12)),
            }]))
            .await
            .expect("draining writer advances prefix");
        for (offset, expected) in [
            (-1, Code::InvalidArgument),
            (13, Code::InvalidArgument),
            // Offset 0 with `finish_write` is a whole upload, which takes no session, so the tail
            // sent as one is judged as a blob and found short.
            (0, Code::InvalidArgument),
            (stale.committed_size, Code::Aborted),
        ] {
            let error = client
                .write(futures::stream::iter([WriteRequest {
                    resource_name: name.clone(),
                    write_offset: offset,
                    finish_write: true,
                    data: upload_bytes(compression, payload.slice(12..)),
                }]))
                .await
                .expect_err("mismatched resume offset");
            assert_eq!(error.code(), expected, "{compression:?}, offset {offset}");
            let settled = client
                .query_write_status(QueryWriteStatusRequest {
                    resource_name: name.clone(),
                })
                .await
                .expect("rejected resume must preserve staging")
                .into_inner();
            assert_eq!(settled.committed_size, 12);
            assert!(!settled.complete);
            assert!(!store.contains(digest));
        }
        let settled = client
            .query_write_status(QueryWriteStatusRequest {
                resource_name: name.clone(),
            })
            .await
            .expect("re-query settled prefix")
            .into_inner();
        finish_resumed_upload(
            &mut client,
            name,
            compression,
            settled.committed_size,
            payload.slice(12..),
        )
        .await;
        assert_eq!(store.get_bytes(digest), Some(payload));
        handle.abort();
    }

    async fn finish_resumed_upload(
        client: &mut ByteStreamClient<Channel>,
        name: String,
        compression: Compression,
        offset: i64,
        suffix: Bytes,
    ) {
        let decoded_size = offset + i64::try_from(suffix.len()).expect("suffix length");
        let wire = upload_bytes(compression, suffix);
        let split = wire.len() / 2;
        let next_offset = offset + i64::try_from(split).expect("wire chunk length");
        let final_offset = offset + i64::try_from(wire.len()).expect("wire length");
        let response = client
            .write(futures::stream::iter([
                WriteRequest {
                    resource_name: name.clone(),
                    write_offset: offset,
                    finish_write: false,
                    data: wire.slice(..split),
                },
                WriteRequest {
                    resource_name: String::new(),
                    write_offset: next_offset,
                    finish_write: true,
                    data: wire.slice(split..),
                },
            ]))
            .await
            .expect("retry at settled offset")
            .into_inner();
        assert_eq!(response.committed_size, final_offset);
        let complete = client
            .query_write_status(QueryWriteStatusRequest {
                resource_name: name.clone(),
            })
            .await
            .expect("committed blob")
            .into_inner();
        assert!(complete.complete);
        assert_eq!(complete.committed_size, decoded_size);
        let deduplicated = client
            .write(futures::stream::iter([WriteRequest {
                resource_name: name,
                write_offset: 0,
                finish_write: false,
                data: Bytes::new(),
            }]))
            .await
            .expect("write already committed")
            .into_inner();
        assert_eq!(
            deduplicated.committed_size,
            if compression == Compression::Zstd {
                -1
            } else {
                complete.committed_size
            }
        );
    }

    #[tokio::test]
    async fn stale_identity_resume_retries_without_losing_prefix() {
        tokio::time::timeout(
            Duration::from_secs(10),
            check_resume_offsets(Compression::Identity),
        )
        .await
        .expect("resume deadline");
    }

    #[tokio::test]
    async fn stale_zstd_resume_retries_without_losing_prefix() {
        tokio::time::timeout(
            Duration::from_secs(10),
            check_resume_offsets(Compression::Zstd),
        )
        .await
        .expect("resume deadline");
    }

    #[tokio::test]
    async fn write_zstd_rejects_bomb_and_short_circuits_empty() {
        let store = Arc::new(MemoryContentStore::new());
        let (channel, budget, handle) = spawn_service(Arc::clone(&store), 1024 * 1024, 64).await;
        let mut client = ByteStreamClient::new(channel);

        // ZSTD upload works, and ZSTD size+1 bomb is rejected with INVALID_ARGUMENT.
        let zstd_data = Bytes::from(b"compressed-upload-data-".repeat(20));
        let zstd_digest = Digest::from_bytes(&zstd_data);
        let zstd_wire = compress_zstd(&zstd_data, DEFAULT_ZSTD_LEVEL).expect("compress");
        let zstd_name = ResourceName::upload("", "u-zstd", Compression::Zstd, zstd_digest)
            .expect("name")
            .to_string();
        let zstd_len = i64::try_from(zstd_wire.len()).expect("len");
        let zstd_resp = client
            .write(futures::stream::iter(vec![WriteRequest {
                resource_name: zstd_name,
                write_offset: 0,
                finish_write: true,
                data: zstd_wire,
            }]))
            .await
            .expect("zstd write")
            .into_inner();
        assert_eq!(zstd_resp.committed_size, zstd_len);
        assert_eq!(store.get_bytes(zstd_digest), Some(zstd_data));

        let bomb_raw = vec![0_u8; 256 * 1024];
        let bomb_wire = compress_zstd(&bomb_raw, DEFAULT_ZSTD_LEVEL).expect("compress bomb");
        let claimed = Digest::new([0x33_u8; 32], 64);
        let bomb_name = ResourceName::upload("", "u-bomb", Compression::Zstd, claimed)
            .expect("name")
            .to_string();
        let bomb_err = client
            .write(futures::stream::iter(vec![WriteRequest {
                resource_name: bomb_name,
                write_offset: 0,
                finish_write: true,
                data: bomb_wire,
            }]))
            .await
            .expect_err("zstd bomb rejected");
        assert_eq!(bomb_err.code(), Code::InvalidArgument);
        assert!(!store.contains(claimed));
        assert_eq!(budget.available(), budget.capacity());

        // 4. Digest::EMPTY write short-circuits.
        store.reset_calls();
        let empty_name = ResourceName::upload("", "u-empty", Compression::Identity, Digest::EMPTY)
            .expect("name")
            .to_string();
        let empty_resp = client
            .write(futures::stream::iter(vec![WriteRequest {
                resource_name: empty_name,
                write_offset: 0,
                finish_write: true,
                data: Bytes::new(),
            }]))
            .await
            .expect("empty write")
            .into_inner();
        assert_eq!(empty_resp.committed_size, 0);
        assert_eq!(store.write_calls(), 0);

        handle.abort();
    }

    #[tokio::test]
    async fn bytestream_read_respects_inflight_budget_backpressure() {
        let store = Arc::new(MemoryContentStore::new());
        let payload = Bytes::from(vec![0x55_u8; 64]);
        let digest = store.insert(payload.clone());
        let (channel, budget, handle) = spawn_service(Arc::clone(&store), 32, 32).await;
        let mut client = ByteStreamClient::new(channel);

        // Hold all 32 bytes of the budget externally -> Read cannot yield its first 32-byte chunk
        // until the permit is released.
        let held = budget.acquire(32).await.expect("acquire 32");
        let mut stream = client
            .read(ReadRequest {
                resource_name: ResourceName::blob("", Compression::Identity, digest)
                    .expect("name")
                    .to_string(),
                read_offset: 0,
                read_limit: 0,
            })
            .await
            .expect("response header")
            .into_inner();

        let first_frame_fut = tokio::spawn(async move {
            let mut out = Vec::new();
            while let Some(frame) = stream.message().await.expect("frame") {
                out.extend_from_slice(&frame.data);
            }
            Bytes::from(out)
        });

        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            !first_frame_fut.is_finished(),
            "streaming read should wait for in-flight budget"
        );

        drop(held);
        let received = first_frame_fut.await.expect("join");
        assert_eq!(received, payload);
        assert_eq!(budget.available(), 32);

        // Verify direct service ReadStream also drops permits on cancellation.
        let svc = ByteStreamService::new(
            store,
            Arc::new(MemoryUploadSessionStore::default()),
            budget.clone(),
            ByteStreamConfig {
                read_chunk: NonZeroBytes::new(gang_types::Bytes::new(16)).expect("16"),
                max_pending_uploads: NonZeroUsize::new(8).expect("8"),
            },
        );
        let mut direct = <ByteStreamService<MemoryContentStore, MemoryUploadSessionStore> as gang_reapi::google::bytestream::byte_stream_server::ByteStream>::read(
            &svc,
            tonic::Request::new(ReadRequest {
                resource_name: ResourceName::blob("", Compression::Identity, digest)
                    .expect("name")
                    .to_string(),
                read_offset: 0,
                read_limit: 0,
            }),
        )
        .await
        .expect("direct read")
        .into_inner();
        let chunk = direct.next().await.expect("first chunk").expect("ok");
        assert_eq!(chunk.data.len(), 16);
        assert_eq!(budget.available(), 16);
        drop(direct);
        assert_eq!(budget.available(), 32);

        handle.abort();
    }

    #[tokio::test]
    async fn bytestream_write_respects_inflight_budget_backpressure() {
        let store = Arc::new(MemoryContentStore::new());
        let payload = Bytes::from(vec![0x77_u8; 48]);
        let digest = Digest::from_bytes(&payload);
        let (channel, budget, handle) = spawn_service(Arc::clone(&store), 32, 32).await;
        let mut client = ByteStreamClient::new(channel);

        let held = budget.acquire(32).await.expect("acquire full budget");
        let upload_name = ResourceName::upload("", "u-bp", Compression::Identity, digest)
            .expect("name")
            .to_string();
        let write_task = tokio::spawn(async move {
            client
                .write(futures::stream::iter(vec![WriteRequest {
                    resource_name: upload_name,
                    write_offset: 0,
                    finish_write: true,
                    data: payload,
                }]))
                .await
        });

        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            !write_task.is_finished(),
            "streaming write should wait for in-flight budget"
        );

        drop(held);
        let resp = write_task
            .await
            .expect("join")
            .expect("write succeeds")
            .into_inner();
        assert_eq!(resp.committed_size, 48);
        assert!(store.contains(digest));
        assert_eq!(budget.available(), 32);

        handle.abort();
    }

    #[derive(Debug, Default)]
    struct CountedSessions {
        inner: MemoryUploadSessionStore,
        loads: AtomicU64,
        appends: AtomicU64,
        staged_bytes: AtomicU64,
        removes: AtomicU64,
        appended: tokio::sync::Notify,
    }

    impl UploadSessionStore for CountedSessions {
        async fn load(
            &self,
            session: Digest,
            max_chunk: NonZeroUsize,
        ) -> Result<Option<BlobStream>, PortError> {
            self.loads.fetch_add(1, Ordering::Relaxed);
            let Some(mut prefix) = self.inner.load(session, max_chunk).await? else {
                return Ok(None);
            };
            prefix.chunks = Box::pin(prefix.chunks.map(move |chunk| {
                if let Ok(bytes) = &chunk {
                    assert!(
                        bytes.len() <= max_chunk.get(),
                        "staging read exceeds reservation"
                    );
                }
                chunk
            }));
            Ok(Some(prefix))
        }

        async fn append(
            &self,
            session: Digest,
            offset: u64,
            bytes: Bytes,
        ) -> Result<UploadAppend, PortError> {
            self.appends.fetch_add(1, Ordering::Relaxed);
            let length = u64::try_from(bytes.len()).expect("staged length");
            let result = self.inner.append(session, offset, bytes).await?;
            if result == UploadAppend::Appended && length > 0 {
                self.staged_bytes.fetch_add(length, Ordering::Relaxed);
                self.appended.notify_one();
            }
            Ok(result)
        }

        async fn remove(&self, session: Digest) -> Result<(), PortError> {
            self.removes.fetch_add(1, Ordering::Relaxed);
            self.inner.remove(session).await
        }

        async fn remove_if_unchanged(&self, session: Digest, offset: u64) -> Result<(), PortError> {
            self.removes.fetch_add(1, Ordering::Relaxed);
            self.inner.remove_if_unchanged(session, offset).await
        }
    }

    #[derive(Debug)]
    struct CountedStore {
        inner: BudgetedStore,
        finds: AtomicU64,
        writes: AtomicU64,
        fail_write: AtomicBool,
    }

    impl ContentStore for CountedStore {
        /// Knows what it holds, as a store with an existence cache does, and nothing more.
        fn knows_present(&self, digest: &Digest) -> bool {
            self.inner.inner.contains(*digest)
        }

        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.finds.fetch_add(1, Ordering::Relaxed);
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            self.inner.read(digest, range).await
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            self.writes.fetch_add(1, Ordering::Relaxed);
            if self.fail_write.swap(false, Ordering::Relaxed) {
                return Err(PortError::unavailable(std::io::Error::other(
                    "transient CAS failure",
                )));
            }
            self.inner.write(digest, body).await
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    struct CountedUpload {
        channel: Channel,
        store: Arc<CountedStore>,
        sessions: Arc<CountedSessions>,
        budget: InflightBlobBudget,
        server: JoinHandle<()>,
    }

    impl CountedUpload {
        async fn new(capacity: u64, fail_write: bool) -> Self {
            Self::with_timeouts(
                capacity,
                fail_write,
                super::IDLE_STAGE_FLUSH,
                super::IDLE_FINAL_TIMEOUT,
            )
            .await
        }

        async fn with_timeouts(
            capacity: u64,
            fail_write: bool,
            stage: Duration,
            final_byte: Duration,
        ) -> Self {
            let budget = InflightBlobBudget::new(
                NonZeroBytes::new(gang_types::Bytes::new(capacity)).expect("capacity"),
            );
            let store = Arc::new(CountedStore {
                inner: BudgetedStore {
                    inner: MemoryContentStore::new(),
                    budget: budget.clone(),
                    peak_reserved: Arc::default(),
                    decoded_chunks: Arc::default(),
                    replay_tail: AtomicU64::new(0),
                },
                finds: AtomicU64::new(0),
                writes: AtomicU64::new(0),
                fail_write: AtomicBool::new(fail_write),
            });
            let sessions = Arc::new(CountedSessions::default());
            let service = ByteStreamService::with_defaults(
                Arc::clone(&store),
                Arc::clone(&sessions),
                budget.clone(),
            )
            .with_idle_timeouts(stage, final_byte);
            let (channel, server) = serve_service(service).await;
            Self {
                channel,
                store,
                sessions,
                budget,
                server,
            }
        }

        fn assert_stored(&self, payload: &Bytes) {
            assert_eq!(
                self.store
                    .inner
                    .inner
                    .get_bytes(Digest::from_bytes(payload))
                    .as_ref(),
                Some(payload)
            );
            assert_eq!(self.budget.available(), self.budget.capacity());
        }
    }

    impl Drop for CountedUpload {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    fn upload_payload(length: usize, mut state: u32) -> Bytes {
        let mut bytes = vec![0; length];
        for chunk in bytes.chunks_mut(4) {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
        }
        Bytes::from(bytes)
    }

    fn upload_requests(
        name: &str,
        wire: &Bytes,
        chunk_size: usize,
        initial_offset: i64,
    ) -> Vec<WriteRequest> {
        let mut requests = Vec::new();
        let mut offset = initial_offset;
        for start in (0..wire.len()).step_by(chunk_size) {
            let end = start.saturating_add(chunk_size).min(wire.len());
            requests.push(WriteRequest {
                resource_name: if start == 0 {
                    name.to_owned()
                } else {
                    String::new()
                },
                write_offset: offset,
                finish_write: end == wire.len(),
                data: wire.slice(start..end),
            });
            offset += i64::try_from(end - start).expect("chunk size");
        }
        requests
    }

    #[tokio::test]
    async fn large_uploads_coalesce_staging_round_trips() {
        tokio::time::timeout(Duration::from_secs(30), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                let upload = CountedUpload::new(16 * 1024 * 1024, false).await;
                let payload = upload_payload(8_632_942, 7);
                let digest = Digest::from_bytes(&payload);
                let name = ResourceName::upload("", "pnpm", compression, digest)
                    .expect("name")
                    .to_string();
                let wire = upload_bytes(compression, payload.clone());
                ByteStreamClient::new(upload.channel.clone())
                    .write(stream::iter(upload_requests(&name, &wire, 16 * 1024, 0)))
                    .await
                    .expect("coalesced upload");
                upload.assert_stored(&payload);
                assert!(
                    upload.store.finds.load(Ordering::Relaxed) <= 2,
                    "one CAS check per RPC, not per frame"
                );
                assert!(
                    upload.sessions.appends.load(Ordering::Relaxed) <= 3,
                    "stage in MiB blocks, not wire frames"
                );
                assert!(
                    upload.sessions.loads.load(Ordering::Relaxed) <= 2,
                    "load only for publication replay"
                );
            }
        })
        .await
        .expect("large upload deadline");
    }

    #[tokio::test]
    async fn small_uploads_commit_without_staging() {
        tokio::time::timeout(Duration::from_secs(30), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                for length in [16 * 1024, 256 * 1024, super::STAGE_CHUNK_BYTES] {
                    let capacity = match compression {
                        Compression::Identity => u64::try_from(length.max(1024 * 1024)),
                        Compression::Zstd => u64::try_from(length * 2 + 2 * 1024 * 1024),
                    }
                    .expect("capacity");
                    let upload = CountedUpload::new(capacity, false).await;
                    let payload = upload_payload(length, 11);
                    let digest = Digest::from_bytes(&payload);
                    let name = ResourceName::upload("", "unstaged", compression, digest)
                        .expect("name")
                        .to_string();
                    let wire = upload_bytes(compression, payload.clone());
                    let chunk_size = if length == 16 * 1024 {
                        wire.len()
                    } else {
                        16 * 1024
                    };
                    ByteStreamClient::new(upload.channel.clone())
                        .write(stream::iter(upload_requests(&name, &wire, chunk_size, 0)))
                        .await
                        .expect("unstaged upload");
                    upload.assert_stored(&payload);
                    // A whole upload takes no session; one in several frames takes a session
                    // that it opens, never fills, and removes.
                    let sessions = u64::from(chunk_size < wire.len());
                    assert_eq!(upload.sessions.loads.load(Ordering::Relaxed), 0);
                    assert_eq!(upload.sessions.appends.load(Ordering::Relaxed), sessions);
                    assert_eq!(upload.sessions.staged_bytes.load(Ordering::Relaxed), 0);
                    assert_eq!(upload.sessions.removes.load(Ordering::Relaxed), sessions);
                }
            }
        })
        .await
        .expect("unstaged upload deadline");
    }

    /// One 16 KiB blob, named for `compression`, with its wire form.
    fn whole_upload(label: &str, compression: Compression) -> (Bytes, String, Bytes) {
        let payload = upload_payload(16 * 1024, 23);
        let name = ResourceName::upload("", label, compression, Digest::from_bytes(&payload))
            .expect("name")
            .to_string();
        let wire = upload_bytes(compression, payload.clone());
        (payload, name, wire)
    }

    #[tokio::test]
    async fn a_whole_upload_is_one_store_write_and_touches_no_session() {
        tokio::time::timeout(Duration::from_secs(30), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                let upload = CountedUpload::new(1024 * 1024, false).await;
                let (payload, name, wire) = whole_upload("whole", compression);
                let mut client = ByteStreamClient::new(upload.channel.clone());
                let response = client
                    .write(stream::iter(upload_requests(&name, &wire, wire.len(), 0)))
                    .await
                    .expect("whole upload")
                    .into_inner();
                assert_eq!(
                    response.committed_size,
                    i64::try_from(wire.len()).expect("length")
                );
                upload.assert_stored(&payload);
                assert_eq!(upload.store.finds.load(Ordering::Relaxed), 0);
                assert_eq!(upload.store.writes.load(Ordering::Relaxed), 1);
                assert_eq!(upload.sessions.loads.load(Ordering::Relaxed), 0);
                assert_eq!(upload.sessions.appends.load(Ordering::Relaxed), 0);
                assert_eq!(upload.sessions.removes.load(Ordering::Relaxed), 0);

                let status = client
                    .query_write_status(QueryWriteStatusRequest {
                        resource_name: name.clone(),
                    })
                    .await
                    .expect("status after a whole upload")
                    .into_inner();
                assert!(status.complete);
                assert_eq!(
                    status.committed_size,
                    i64::try_from(payload.len()).expect("length")
                );
            }
        })
        .await
        .expect("whole upload deadline");
    }

    #[tokio::test]
    async fn a_whole_upload_of_a_blob_the_store_knows_writes_nothing() {
        tokio::time::timeout(Duration::from_secs(30), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                let upload = CountedUpload::new(1024 * 1024, false).await;
                let (payload, name, wire) = whole_upload("known", compression);
                let mut client = ByteStreamClient::new(upload.channel.clone());
                client
                    .write(stream::iter(upload_requests(&name, &wire, wire.len(), 0)))
                    .await
                    .expect("first upload");
                let again = client
                    .write(stream::iter(upload_requests(&name, &wire, wire.len(), 0)))
                    .await
                    .expect("known blob")
                    .into_inner();
                let expected = match compression {
                    Compression::Identity => i64::try_from(payload.len()).expect("length"),
                    Compression::Zstd => -1,
                };
                assert_eq!(again.committed_size, expected);
                assert_eq!(upload.store.finds.load(Ordering::Relaxed), 0);
                assert_eq!(upload.store.writes.load(Ordering::Relaxed), 1);
                assert_eq!(upload.sessions.appends.load(Ordering::Relaxed), 0);
            }
        })
        .await
        .expect("known blob deadline");
    }

    #[tokio::test]
    async fn a_whole_upload_ignores_a_staged_prefix_of_the_same_name() {
        tokio::time::timeout(Duration::from_secs(30), async {
            let upload = CountedUpload::new(1024 * 1024, false).await;
            let (payload, name, wire) = whole_upload("leftover", Compression::Identity);
            let session = Digest::from_bytes(name.as_bytes());
            upload
                .sessions
                .inner
                .append(session, 0, payload.slice(..1024))
                .await
                .expect("stage a prefix");
            ByteStreamClient::new(upload.channel.clone())
                .write(stream::iter(upload_requests(&name, &wire, wire.len(), 0)))
                .await
                .expect("whole upload over a staged prefix");
            upload.assert_stored(&payload);
            // Nothing removes the prefix: it ends with the session's lifetime, and no later
            // request can use it, because the blob is complete.
            assert_eq!(upload.sessions.removes.load(Ordering::Relaxed), 0);
            let leftover = upload
                .sessions
                .inner
                .load(session, NonZeroUsize::MIN)
                .await
                .expect("load")
                .expect("the staged prefix is still there");
            assert_eq!(leftover.size, 1024);
            let status = ByteStreamClient::new(upload.channel.clone())
                .query_write_status(QueryWriteStatusRequest {
                    resource_name: name,
                })
                .await
                .expect("status")
                .into_inner();
            assert!(status.complete);
        })
        .await
        .expect("leftover prefix deadline");
    }

    #[tokio::test]
    async fn a_resumable_upload_survives_a_whole_upload_of_the_same_name() {
        tokio::time::timeout(Duration::from_secs(30), async {
            let upload = CountedUpload::new(1024 * 1024, false).await;
            let (payload, name, wire) = whole_upload("both", Compression::Identity);
            let half = wire.len() / 2;
            let (frames, receiver) = tokio::sync::mpsc::channel(2);
            let resumable = tokio::spawn({
                let channel = upload.channel.clone();
                async move {
                    ByteStreamClient::new(channel)
                        .write(stream::unfold(receiver, |mut receiver| async move {
                            receiver.recv().await.map(|frame| (frame, receiver))
                        }))
                        .await
                }
            });
            frames
                .send(WriteRequest {
                    resource_name: name.clone(),
                    write_offset: 0,
                    finish_write: false,
                    data: wire.slice(..half),
                })
                .await
                .expect("first half");
            while upload.sessions.appends.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
            ByteStreamClient::new(upload.channel.clone())
                .write(stream::iter(upload_requests(&name, &wire, wire.len(), 0)))
                .await
                .expect("whole upload beside a resumable one");
            frames
                .send(WriteRequest {
                    resource_name: String::new(),
                    write_offset: i64::try_from(half).expect("offset"),
                    finish_write: true,
                    data: wire.slice(half..),
                })
                .await
                .expect("second half");
            drop(frames);
            resumable
                .await
                .expect("resumable task")
                .expect("the resumable upload still finishes");
            upload.assert_stored(&payload);
            let session = Digest::from_bytes(name.as_bytes());
            assert!(
                upload
                    .sessions
                    .inner
                    .load(session, NonZeroUsize::MIN)
                    .await
                    .expect("load")
                    .is_none(),
                "the resumable upload removed its own session"
            );
        })
        .await
        .expect("both uploads deadline");
    }

    #[tokio::test]
    async fn a_whole_upload_with_the_wrong_digest_stores_nothing_and_touches_no_session() {
        tokio::time::timeout(Duration::from_secs(30), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                let upload = CountedUpload::new(1024 * 1024, false).await;
                let (payload, _, _) = whole_upload("wrong", compression);
                let mut other = payload.to_vec();
                other[0] ^= 1;
                let wire = upload_bytes(compression, Bytes::from(other));
                let name =
                    ResourceName::upload("", "wrong", compression, Digest::from_bytes(&payload))
                        .expect("name")
                        .to_string();
                let error = ByteStreamClient::new(upload.channel.clone())
                    .write(stream::iter(upload_requests(&name, &wire, wire.len(), 0)))
                    .await
                    .expect_err("wrong digest");
                assert!(
                    matches!(error.code(), Code::InvalidArgument | Code::DataLoss),
                    "{error:?}"
                );
                assert!(
                    !upload
                        .store
                        .inner
                        .inner
                        .contains(Digest::from_bytes(&payload))
                );
                assert_eq!(upload.sessions.appends.load(Ordering::Relaxed), 0);
                assert_eq!(upload.budget.available(), upload.budget.capacity());
            }
        })
        .await
        .expect("wrong digest deadline");
    }

    #[tokio::test]
    async fn unstaged_publication_failure_leaves_the_upload_at_zero() {
        tokio::time::timeout(Duration::from_secs(10), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                for single_frame in [true, false] {
                    let upload = CountedUpload::new(1024 * 1024, true).await;
                    let payload = upload_payload(128 * 1024, 41);
                    let name = ResourceName::upload(
                        "",
                        "zero-retry",
                        compression,
                        Digest::from_bytes(&payload),
                    )
                    .expect("name")
                    .to_string();
                    let wire = upload_bytes(compression, payload.clone());
                    let mut client = ByteStreamClient::new(upload.channel.clone());
                    let frame_size = if single_frame { wire.len() } else { 16 * 1024 };
                    let error = client
                        .write(stream::iter(upload_requests(&name, &wire, frame_size, 0)))
                        .await
                        .expect_err("first publication fails");
                    assert_eq!(error.code(), Code::Unavailable);
                    assert_eq!(upload.sessions.staged_bytes.load(Ordering::Relaxed), 0);
                    // Frames open a session at zero; a whole upload never has one. Either way the
                    // upload reads as not started.
                    assert_eq!(
                        upload.sessions.appends.load(Ordering::Relaxed),
                        u64::from(!single_frame)
                    );
                    assert_eq!(upload.budget.available(), upload.budget.capacity());
                    let status = client
                        .query_write_status(QueryWriteStatusRequest {
                            resource_name: name.clone(),
                        })
                        .await
                        .expect("known zero prefix")
                        .into_inner();
                    assert_eq!(status.committed_size, 0);
                    assert!(!status.complete);
                    client
                        .write(stream::iter(upload_requests(&name, &wire, 16 * 1024, 0)))
                        .await
                        .expect("retry from zero");
                    upload.assert_stored(&payload);
                }
            }
        })
        .await
        .expect("zero retry deadline");
    }

    #[tokio::test]
    async fn a_stale_zero_offset_upload_preserves_the_advanced_prefix() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let upload = CountedUpload::new(1024 * 1024, false).await;
            let payload = Bytes::from_static(b"valid-complete-stale-upload");
            let digest = Digest::from_bytes(&payload);
            let name = ResourceName::upload("", "stale-zero", Compression::Identity, digest)
                .expect("name")
                .to_string();
            let session = Digest::from_bytes(name.as_bytes());
            let mut client = ByteStreamClient::new(upload.channel.clone());
            client
                .write(stream::iter([WriteRequest {
                    resource_name: name.clone(),
                    write_offset: 0,
                    finish_write: false,
                    data: payload.slice(..5),
                }]))
                .await
                .expect("seed prefix");
            // In several frames it is a resumption from zero, which the advanced prefix refuses.
            let error = client
                .write(stream::iter(upload_requests(&name, &payload, 3, 0)))
                .await
                .expect_err("stale framed upload");
            assert_eq!(error.code(), Code::Aborted);
            assert_prefix_preserved(&upload, session, &payload).await;
            assert_eq!(upload.store.inner.inner.get_bytes(digest), None);
            // In one frame it needs no prefix: it is stored, and the prefix is left alone.
            client
                .write(stream::iter(upload_requests(
                    &name,
                    &payload,
                    payload.len(),
                    0,
                )))
                .await
                .expect("a whole upload does not depend on the staged prefix");
            assert_prefix_preserved(&upload, session, &payload).await;
            upload.assert_stored(&payload);
            client
                .write(stream::iter(upload_requests(
                    &name,
                    &payload.slice(5..),
                    3,
                    5,
                )))
                .await
                .expect("resuming a complete blob answers complete");
            upload.assert_stored(&payload);
        })
        .await
        .expect("stale zero deadline");
    }

    async fn assert_prefix_preserved(upload: &CountedUpload, session: Digest, payload: &Bytes) {
        let prefix = upload
            .sessions
            .inner
            .load(
                session,
                NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1),
            )
            .await
            .expect("load")
            .expect("prefix preserved");
        assert_eq!(prefix.size, 5);
        assert_eq!(
            prefix.collect().await.expect("prefix data"),
            payload.slice(..5)
        );
    }

    #[tokio::test]
    async fn full_prefix_query_retries_transient_publication_without_losing_staging() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let upload = CountedUpload::new(1, true).await;
            let payload = Bytes::from_static(b"full-prefix-query");
            let digest = Digest::from_bytes(&payload);
            let name = ResourceName::upload("", "query-retry", Compression::Identity, digest)
                .expect("name")
                .to_string();
            let session = Digest::from_bytes(name.as_bytes());
            upload
                .sessions
                .inner
                .append(session, 0, payload.clone())
                .await
                .expect("seed prefix");
            let mut client = ByteStreamClient::new(upload.channel.clone());
            let request = QueryWriteStatusRequest {
                resource_name: name,
            };
            let error = client
                .query_write_status(request.clone())
                .await
                .expect_err("transient write failure");
            assert_eq!(error.code(), Code::Unavailable);
            let prefix = upload
                .sessions
                .inner
                .load(session, NonZeroUsize::MIN)
                .await
                .expect("load")
                .expect("transient failure preserves session");
            assert_eq!(prefix.size, digest.size());
            assert_eq!(prefix.collect().await.expect("prefix"), payload);
            assert_eq!(upload.budget.available(), 1);
            let status = client
                .query_write_status(request)
                .await
                .expect("retry query")
                .into_inner();
            assert!(status.complete);
            assert_eq!(
                status.committed_size,
                i64::try_from(digest.size()).expect("size")
            );
            assert!(
                upload
                    .sessions
                    .inner
                    .load(session, NonZeroUsize::MIN)
                    .await
                    .expect("cleanup")
                    .is_none()
            );
            upload.assert_stored(&payload);
        })
        .await
        .expect("publication retry deadline");
    }

    #[tokio::test]
    async fn corrupt_full_prefix_query_rejects_and_cleans_staging() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let upload = CountedUpload::new(32, false).await;
            let digest = Digest::from_bytes(b"valid");
            let name = ResourceName::upload("", "corrupt-query", Compression::Identity, digest)
                .expect("name")
                .to_string();
            let session = Digest::from_bytes(name.as_bytes());
            upload
                .sessions
                .inner
                .append(session, 0, Bytes::from_static(b"wrong"))
                .await
                .expect("corrupt legacy prefix");
            let error = ByteStreamClient::new(upload.channel.clone())
                .query_write_status(QueryWriteStatusRequest {
                    resource_name: name,
                })
                .await
                .expect_err("reject corrupt complete prefix");
            assert_eq!(error.code(), Code::InvalidArgument);
            assert!(
                upload
                    .sessions
                    .inner
                    .load(session, NonZeroUsize::MIN)
                    .await
                    .expect("cleanup")
                    .is_none()
            );
            assert!(!upload.store.inner.inner.contains(digest));
            assert_eq!(upload.budget.available(), upload.budget.capacity());
        })
        .await
        .expect("corrupt prefix deadline");
    }

    #[tokio::test]
    async fn finish_write_without_eof_releases_permits_and_preserves_checkpoint() {
        tokio::time::timeout(Duration::from_secs(5), async {
            for capacity in [1, 64] {
                for direct in [false, true] {
                    let upload = CountedUpload::with_timeouts(
                        capacity,
                        false,
                        Duration::from_millis(10),
                        Duration::from_millis(30),
                    )
                    .await;
                    let payload = Bytes::from_static(b"abc");
                    let name = ResourceName::upload(
                        "",
                        "missing-eof",
                        Compression::Identity,
                        Digest::from_bytes(&payload),
                    )
                    .expect("name")
                    .to_string();
                    let (sender, receiver) = tokio::sync::mpsc::channel(4);
                    let mut requests =
                        upload_requests(&name, &payload, if direct { 3 } else { 1 }, 0);
                    for request in requests.drain(..) {
                        sender.send(request).await.expect("request");
                    }
                    let mut client = ByteStreamClient::new(upload.channel.clone());
                    let error = client
                        .write(tokio_stream::wrappers::ReceiverStream::new(receiver))
                        .await
                        .expect_err("finish_write requires bounded EOF");
                    assert_eq!(error.code(), Code::Aborted);
                    assert_eq!(upload.budget.available(), capacity);
                    let status = client
                        .query_write_status(QueryWriteStatusRequest {
                            resource_name: name.clone(),
                        })
                        .await
                        .expect("checkpoint retained")
                        .into_inner();
                    let expected_offset = if direct { 0 } else { 2 };
                    assert_eq!(status.committed_size, expected_offset);
                    assert!(!status.complete);
                    drop(sender);
                    let offset = usize::try_from(expected_offset).expect("offset");
                    client
                        .write(stream::iter(upload_requests(
                            &name,
                            &payload.slice(offset..),
                            1,
                            expected_offset,
                        )))
                        .await
                        .expect("resume checkpoint");
                    upload.assert_stored(&payload);
                }
            }
        })
        .await
        .expect("finish EOF deadline");
    }

    #[tokio::test]
    async fn empty_frames_cannot_extend_the_final_byte_deadline() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let upload = CountedUpload::with_timeouts(
                1,
                false,
                Duration::from_millis(10),
                Duration::from_millis(30),
            )
            .await;
            let payload = Bytes::from_static(b"a");
            let name = ResourceName::upload(
                "",
                "empty-stall",
                Compression::Identity,
                Digest::from_bytes(&payload),
            )
            .expect("name")
            .to_string();
            let (sender, receiver) = tokio::sync::mpsc::channel(1);
            sender
                .send(WriteRequest {
                    resource_name: name.clone(),
                    write_offset: 0,
                    finish_write: false,
                    data: payload.clone(),
                })
                .await
                .expect("final byte");
            let (finished, mut completion) = tokio::sync::oneshot::channel();
            let sending = async {
                let mut sent = 0;
                loop {
                    let message = WriteRequest {
                        resource_name: String::new(),
                        write_offset: 1,
                        finish_write: false,
                        data: Bytes::new(),
                    };
                    tokio::select! {
                        result = sender.send(message) => {
                            if result.is_err() { break; }
                            sent += 1;
                        }
                        _ = &mut completion => break,
                    }
                }
                sent
            };
            let mut client = ByteStreamClient::new(upload.channel.clone());
            let writing = async {
                let result = client
                    .write(tokio_stream::wrappers::ReceiverStream::new(receiver))
                    .await;
                let _ = finished.send(());
                result
            };
            let (result, sent) = tokio::join!(writing, sending);
            assert!(sent > 1, "exercise repeated empty frames");
            assert_eq!(
                result
                    .expect_err("empty frames must not keep the permit alive")
                    .code(),
                Code::Aborted
            );
            assert_eq!(upload.budget.available(), 1);
            let status = client
                .query_write_status(QueryWriteStatusRequest {
                    resource_name: name,
                })
                .await
                .expect("known prefix")
                .into_inner();
            assert_eq!(status.committed_size, 0);
            assert!(!status.complete);
        })
        .await
        .expect("empty frame deadline");
    }

    #[tokio::test]
    async fn thousands_of_tiny_frames_share_one_permit_until_idle_checkpoint() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let budget = InflightBlobBudget::new(NonZeroBytes::kib(8));
            let mut buffer = super::UploadBuffer::default();
            for count in 1..=4096_usize {
                let target_cap = count.next_power_of_two();
                let extra = target_cap.saturating_sub(buffer.reserved());
                if extra > 0 {
                    buffer.add_permit(
                        budget
                            .acquire(u64::try_from(extra).expect("extra"))
                            .await
                            .expect("permit"),
                    );
                    buffer.grow_to(target_cap);
                }
                buffer.bytes.extend_from_slice(&[0x5A]);
                assert!(
                    buffer.bytes.capacity() <= buffer.reserved(),
                    "allocated capacity {} exceeds reserved {}",
                    buffer.bytes.capacity(),
                    buffer.reserved()
                );
                assert_eq!(
                    buffer.permit.as_ref().expect("single permit").bytes(),
                    u64::try_from(target_cap).expect("cap")
                );
            }
            buffer.bytes = bytes::BytesMut::from(&buffer.bytes[4095..]);
            buffer.shrink_to_capacity();
            assert_eq!(buffer.bytes.capacity(), 1);
            assert_eq!(buffer.permit.as_ref().expect("last byte").bytes(), 1);
            buffer.bytes = bytes::BytesMut::new();
            buffer.shrink_to_capacity();
            assert!(buffer.permit.is_none());
            assert_eq!(budget.available(), budget.capacity());
            let upload = CountedUpload::with_timeouts(
                8192,
                false,
                Duration::from_millis(20),
                Duration::from_secs(2),
            )
            .await;
            let payload = upload_payload(4096, 47);
            let name = ResourceName::upload(
                "",
                "tiny-frames",
                Compression::Identity,
                Digest::from_bytes(&payload),
            )
            .expect("name")
            .to_string();
            let mut requests = upload_requests(&name, &payload, 1, 0);
            requests.last_mut().expect("last frame").finish_write = false;
            let (sender, receiver) = tokio::sync::mpsc::channel(1);
            let checkpoint = async {
                upload.sessions.appended.notified().await;
                let status = ByteStreamClient::new(upload.channel.clone())
                    .query_write_status(QueryWriteStatusRequest {
                        resource_name: name.clone(),
                    })
                    .await
                    .expect("idle status")
                    .into_inner();
                assert_eq!(status.committed_size, 4095);
                assert!(!status.complete);
                assert_eq!(upload.budget.available(), 8191);
                sender
                    .send(WriteRequest {
                        resource_name: String::new(),
                        write_offset: 4096,
                        finish_write: true,
                        data: Bytes::new(),
                    })
                    .await
                    .expect("finish");
                drop(sender);
            };
            let mut client = ByteStreamClient::new(upload.channel.clone());
            let writing = client.write(
                stream::iter(requests).chain(tokio_stream::wrappers::ReceiverStream::new(receiver)),
            );
            let (result, ()) = tokio::join!(writing, checkpoint);
            result.expect("complete tiny-frame upload");
            upload.assert_stored(&payload);
            assert_eq!(upload.budget.available(), upload.budget.capacity());
        })
        .await
        .expect("tiny frame deadline");
    }

    #[tokio::test]
    async fn large_staged_chunks_replay_under_small_work_reservations() {
        tokio::time::timeout(Duration::from_secs(10), async {
            for capacity in [1, 32] {
                let upload = CountedUpload::new(capacity, false).await;
                let payload = upload_payload(64 * 1024 + 1, 53);
                let name = ResourceName::upload(
                    "",
                    "bounded-replay",
                    Compression::Identity,
                    Digest::from_bytes(&payload),
                )
                .expect("name")
                .to_string();
                upload
                    .sessions
                    .inner
                    .append(
                        Digest::from_bytes(name.as_bytes()),
                        0,
                        payload.slice(..64 * 1024),
                    )
                    .await
                    .expect("large staged chunk");
                ByteStreamClient::new(upload.channel.clone())
                    .write(stream::iter(upload_requests(
                        &name,
                        &payload.slice(64 * 1024..),
                        1,
                        64 * 1024,
                    )))
                    .await
                    .expect("bounded replay");
                upload.assert_stored(&payload);
                assert_eq!(upload.budget.available(), capacity);
            }
        })
        .await
        .expect("bounded replay deadline");
    }

    #[tokio::test]
    async fn stalled_final_byte_releases_the_shared_budget() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let upload = CountedUpload::with_timeouts(
                1,
                false,
                Duration::from_millis(20),
                Duration::from_millis(60),
            )
            .await;
            let payload = Bytes::from_static(b"a");
            let name = ResourceName::upload(
                "",
                "stalled-byte",
                Compression::Identity,
                Digest::from_bytes(&payload),
            )
            .expect("name")
            .to_string();
            let (sender, receiver) = tokio::sync::mpsc::channel(1);
            sender
                .send(WriteRequest {
                    resource_name: name.clone(),
                    write_offset: 0,
                    finish_write: false,
                    data: payload.clone(),
                })
                .await
                .expect("first byte");
            let error = ByteStreamClient::new(upload.channel.clone())
                .write(tokio_stream::wrappers::ReceiverStream::new(receiver))
                .await
                .expect_err("stalled stream aborts");
            assert_eq!(error.code(), Code::Aborted);
            assert_eq!(upload.budget.available(), 1);
            let mut client = ByteStreamClient::new(upload.channel.clone());
            let status = client
                .query_write_status(QueryWriteStatusRequest {
                    resource_name: name.clone(),
                })
                .await
                .expect("durable zero")
                .into_inner();
            assert_eq!(status.committed_size, 0);
            assert!(!status.complete);
            client
                .write(stream::iter(upload_requests(&name, &payload, 1, 0)))
                .await
                .expect("resume after timeout");
            upload.assert_stored(&payload);
            drop(sender);
        })
        .await
        .expect("stalled upload deadline");
    }

    #[tokio::test]
    async fn replay_accounts_for_both_prefix_work_and_retained_tail() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let upload = CountedUpload::new(128 * 1024, false).await;
            let payload = upload_payload(96 * 1024, 43);
            let name = ResourceName::upload(
                "",
                "replay-budget",
                Compression::Identity,
                Digest::from_bytes(&payload),
            )
            .expect("name")
            .to_string();
            let mut client = ByteStreamClient::new(upload.channel.clone());
            client
                .write(stream::iter([WriteRequest {
                    resource_name: name.clone(),
                    write_offset: 0,
                    finish_write: false,
                    data: payload.slice(..64 * 1024),
                }]))
                .await
                .expect("stage prefix");
            upload
                .store
                .inner
                .replay_tail
                .store(32 * 1024, Ordering::Relaxed);
            client
                .write(stream::iter(upload_requests(
                    &name,
                    &payload.slice(64 * 1024..),
                    16 * 1024,
                    64 * 1024,
                )))
                .await
                .expect("replay with retained tail");
            assert_eq!(
                upload.store.inner.peak_reserved.load(Ordering::Relaxed),
                96 * 1024
            );
            upload.assert_stored(&payload);
        })
        .await
        .expect("replay budget deadline");
    }

    #[tokio::test]
    async fn replay_holds_all_tail_permits_until_the_last_slice_is_consumed() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let budget = InflightBlobBudget::new(NonZeroBytes::kib(192));
            let mut tail = bytes::BytesMut::with_capacity(128 * 1024);
            tail.resize(128 * 1024, 7);
            let buffer = super::UploadBuffer {
                bytes: tail,
                permit: Some(budget.acquire(128 * 1024).await.expect("tail permit")),
            };
            let checked = budget.clone();
            let prefix = BlobStream {
                size: 64 * 1024,
                chunks: Box::pin(stream::once(async move {
                    assert_eq!(
                        checked.available(),
                        0,
                        "reserve work before polling staging"
                    );
                    Ok(Bytes::from(vec![3; 64 * 1024]))
                })),
            };
            let work = budget.acquire(64 * 1024).await.expect("work permit");
            let mut replay = super::replay_upload(Some(prefix), buffer, Some(work));
            drop(replay.next().await.expect("prefix").expect("read"));
            assert_eq!(budget.available(), 0);
            drop(replay.next().await.expect("first tail").expect("read"));
            assert_eq!(budget.available(), 64 * 1024);
            drop(replay.next().await.expect("last tail").expect("read"));
            assert_eq!(
                budget.available(),
                64 * 1024,
                "last yielded slice still owns the allocation"
            );
            assert!(replay.next().await.is_none());
            assert_eq!(budget.available(), budget.capacity());
        })
        .await
        .expect("tail allocation deadline");
    }

    async fn write_saturated_zstd_tail(
        upload: &CountedUpload,
        name: &str,
        wire: &Bytes,
        hold_bytes: u64,
    ) -> Status {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let mut frames = upload_requests(name, wire, 1, 1);
        frames.last_mut().expect("last frame").finish_write = false;
        let wire_end = 1 + i64::try_from(wire.len()).expect("wire len");
        let mut writing_client = ByteStreamClient::new(upload.channel.clone());
        let writing = writing_client.write(
            stream::iter(frames).chain(tokio_stream::wrappers::ReceiverStream::new(receiver)),
        );
        let drive = async {
            // Wait for the server to finish decoding the tail and flush all but the final byte
            // (1st append is the 0-byte resume checkpoint; 2nd is the idle stage flush).
            upload.sessions.appended.notified().await;
            upload.sessions.appended.notified().await;
            assert_eq!(upload.budget.available(), 0);
            let mut peer = std::pin::pin!(upload.budget.acquire(hold_bytes));
            assert!(futures::poll!(peer.as_mut()).is_pending());
            sender
                .send(WriteRequest {
                    resource_name: String::new(),
                    write_offset: wire_end,
                    finish_write: true,
                    data: Bytes::new(),
                })
                .await
                .expect("finalize");
            drop(sender);
            peer.await.expect("peer acquires released decoder bytes")
        };
        let (result, held) = tokio::join!(writing, drive);
        drop(held);
        result.expect_err("publication fails after releasing the full tail")
    }

    fn saturated_budget(compression: Compression, wire: &[u8]) -> (u64, Option<u64>) {
        match compression {
            Compression::Identity => (1, None),
            Compression::Zstd => {
                let mut probe = gang_cas::ZstdDecoder::new(
                    2,
                    NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1),
                )
                .expect("probe");
                let gang_cas::FrameBudget::Ready { required_bytes, .. } =
                    probe.prepare_frame(wire).expect("frame header")
                else {
                    panic!("complete frame");
                };
                // Leave exact `upload_chunk_size` (64 KiB) once a queued peer claims
                // `required_bytes` as `release_decoder` frees the decoder permit.
                (required_bytes + 64 * 1024, Some(required_bytes))
            }
        }
    }

    #[tokio::test]
    async fn saturated_publication_failure_preserves_monotonic_status() {
        tokio::time::timeout(Duration::from_secs(10), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                let payload = Bytes::from_static(b"abc");
                let wire = upload_bytes(compression, payload.slice(1..));
                let (capacity, peer_hold) = saturated_budget(compression, &wire);
                let upload = CountedUpload::with_timeouts(
                    capacity,
                    true,
                    Duration::from_millis(20),
                    Duration::from_secs(10),
                )
                .await;
                let name = ResourceName::upload(
                    "",
                    "saturated-retry",
                    compression,
                    Digest::from_bytes(&payload),
                )
                .expect("name")
                .to_string();
                let mut client = ByteStreamClient::new(upload.channel.clone());
                let seeded = client
                    .write(stream::iter([WriteRequest {
                        resource_name: name.clone(),
                        write_offset: 0,
                        finish_write: false,
                        data: upload_bytes(compression, payload.slice(..1)),
                    }]))
                    .await
                    .expect("seed prefix")
                    .into_inner();
                assert_eq!(
                    seeded.committed_size, 1,
                    "acknowledge the durable prefix before failure"
                );
                let error = if let Some(hold_bytes) = peer_hold {
                    write_saturated_zstd_tail(&upload, &name, &wire, hold_bytes).await
                } else {
                    client
                        .write(stream::iter(upload_requests(&name, &wire, 1, 1)))
                        .await
                        .expect_err("publication fails after releasing the full tail")
                };
                assert_eq!(error.code(), Code::Unavailable);
                assert_eq!(upload.budget.available(), capacity);
                let session = Digest::from_bytes(name.as_bytes());
                assert_eq!(
                    upload
                        .sessions
                        .inner
                        .load(
                            session,
                            NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                        )
                        .await
                        .expect("load")
                        .expect("full fallback")
                        .size,
                    3
                );
                let status = client
                    .query_write_status(QueryWriteStatusRequest {
                        resource_name: name.clone(),
                    })
                    .await
                    .expect("publish fallback")
                    .into_inner();
                assert!(
                    status.committed_size >= 1,
                    "acknowledged prefix must never regress"
                );
                assert_eq!(status.committed_size, 3);
                assert!(status.complete);
                assert!(
                    upload
                        .sessions
                        .inner
                        .load(session, NonZeroUsize::MIN)
                        .await
                        .expect("load")
                        .is_none()
                );
                upload.assert_stored(&payload);
            }
        })
        .await
        .expect("saturated retry deadline");
    }

    #[tokio::test]
    async fn failed_publication_retains_a_resumable_nonfinal_offset() {
        tokio::time::timeout(Duration::from_secs(30), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                let upload = CountedUpload::new(16 * 1024 * 1024, true).await;
                let payload = upload_payload(8_632_942, 17);
                let digest = Digest::from_bytes(&payload);
                let name = ResourceName::upload("", "publication-retry", compression, digest)
                    .expect("name")
                    .to_string();
                let wire = upload_bytes(compression, payload.clone());
                let mut client = ByteStreamClient::new(upload.channel.clone());
                let error = client
                    .write(stream::iter(upload_requests(&name, &wire, 16 * 1024, 0)))
                    .await
                    .expect_err("first CAS publication fails");
                assert_eq!(error.code(), Code::Unavailable);
                assert_eq!(upload.store.inner.inner.get_bytes(digest), None);
                assert_eq!(upload.budget.available(), upload.budget.capacity());
                let status = client
                    .query_write_status(QueryWriteStatusRequest {
                        resource_name: name.clone(),
                    })
                    .await
                    .expect("durable prefix")
                    .into_inner();
                assert!(!status.complete);
                assert!(
                    status.committed_size > 0,
                    "large upload must retain its staged prefix"
                );
                assert!(
                    status.committed_size < i64::try_from(digest.size()).expect("size"),
                    "Bazel Chunker.seek must leave at least one byte for onReady"
                );
                let suffix = upload_bytes(
                    compression,
                    payload.slice(usize::try_from(status.committed_size).expect("offset")..),
                );
                client
                    .write(stream::iter(upload_requests(
                        &name,
                        &suffix,
                        16 * 1024,
                        status.committed_size,
                    )))
                    .await
                    .expect("resume at Bazel's queried offset");
                upload.assert_stored(&payload);
            }
        })
        .await
        .expect("publication retry deadline");
    }

    #[tokio::test]
    async fn idle_checkpoint_keeps_the_final_byte_in_memory() {
        tokio::time::timeout(Duration::from_secs(10), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                let upload = CountedUpload::new(1024 * 1024, false).await;
                let payload = upload_payload(256 * 1024, 23);
                let digest = Digest::from_bytes(&payload);
                let name = ResourceName::upload("", "idle-final-byte", compression, digest)
                    .expect("name")
                    .to_string();
                let wire = upload_bytes(compression, payload.clone());
                let wire_size = i64::try_from(wire.len()).expect("wire size");
                let (sender, receiver) = tokio::sync::mpsc::channel(1);
                let mut frames = upload_requests(&name, &wire, 16 * 1024, 0);
                frames.last_mut().expect("last frame").finish_write = false;
                let mut client = ByteStreamClient::new(upload.channel.clone());
                let writing = client.write(
                    stream::iter(frames)
                        .chain(tokio_stream::wrappers::ReceiverStream::new(receiver)),
                );
                let checkpoint = async {
                    // An append notification proves the production idle timer fired.
                    upload.sessions.appended.notified().await;
                    let status = ByteStreamClient::new(upload.channel.clone())
                        .query_write_status(QueryWriteStatusRequest {
                            resource_name: name,
                        })
                        .await
                        .expect("idle status")
                        .into_inner();
                    assert!(!status.complete);
                    assert_eq!(
                        status.committed_size,
                        i64::try_from(digest.size() - 1).expect("offset")
                    );
                    sender
                        .send(WriteRequest {
                            resource_name: String::new(),
                            write_offset: wire_size,
                            finish_write: true,
                            data: Bytes::new(),
                        })
                        .await
                        .expect("finalize");
                    drop(sender);
                };
                let (result, ()) = tokio::join!(writing, checkpoint);
                result.expect("commit after idle checkpoint");
                upload.assert_stored(&payload);
            }
        })
        .await
        .expect("idle checkpoint deadline");
    }

    #[tokio::test]
    async fn concurrent_multiframe_uploads_release_tight_budgets() {
        tokio::time::timeout(Duration::from_secs(15), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                let capacity = match compression {
                    Compression::Identity => 64 * 1024,
                    Compression::Zstd => 768 * 1024,
                };
                let upload = CountedUpload::new(capacity, false).await;
                let first = upload_payload(256 * 1024, 29);
                let second = upload_payload(256 * 1024, 31);
                let write = |payload: Bytes, id: &'static str| {
                    let channel = upload.channel.clone();
                    async move {
                        let name =
                            ResourceName::upload("", id, compression, Digest::from_bytes(&payload))
                                .expect("name")
                                .to_string();
                        let wire = upload_bytes(compression, payload);
                        ByteStreamClient::new(channel)
                            .write(stream::iter(upload_requests(&name, &wire, 16 * 1024, 0)))
                            .await
                            .expect("concurrent multiframe write");
                    }
                };
                tokio::join!(
                    write(first.clone(), "tight-first"),
                    write(second.clone(), "tight-second")
                );
                upload.assert_stored(&first);
                upload.assert_stored(&second);
            }
        })
        .await
        .expect("tight concurrent upload deadline");
    }

    #[tokio::test]
    async fn non_power_of_two_budget_zstd_staging_stays_within_reserved_capacity() {
        tokio::time::timeout(Duration::from_secs(15), async {
            // 48 KiB is non-power-of-two; stage_target and ZstdDecoder must share the 32 KiB floor.
            let upload = CountedUpload::new(48 * 1024, false).await;
            assert_eq!(super::stage_target(&upload.budget), 32 * 1024);
            assert_eq!(super::stage_chunk_size(&upload.budget), 32 * 1024);
            let payload = upload_payload(256 * 1024, 53);
            let digest = Digest::from_bytes(&payload);
            let mut decoder =
                super::upload_decoder(Compression::Zstd, digest.size(), &upload.budget)
                    .expect("decoder")
                    .expect("zstd decoder");
            let wire = upload_bytes(Compression::Zstd, payload.clone());
            let mut buffer = super::UploadBuffer::default();
            let (_, plain) = decoder.decode(&wire).expect("decode first chunk");
            assert!(plain.len() <= 32 * 1024);
            let target_cap = plain.len().next_power_of_two();
            buffer.add_permit(
                upload
                    .budget
                    .acquire(u64::try_from(target_cap).expect("cap"))
                    .await
                    .expect("permit"),
            );
            buffer.grow_to(target_cap);
            buffer.bytes.extend_from_slice(plain);
            assert!(buffer.bytes.capacity() <= buffer.reserved());
            drop(buffer);
            assert_eq!(upload.budget.available(), upload.budget.capacity());

            let upload_e2e = CountedUpload::new(768 * 1024, false).await;
            assert_eq!(super::stage_target(&upload_e2e.budget), 512 * 1024);
            let name = ResourceName::upload("", "non-pow2-zstd", Compression::Zstd, digest)
                .expect("name")
                .to_string();
            ByteStreamClient::new(upload_e2e.channel.clone())
                .write(stream::iter(upload_requests(&name, &wire, 8 * 1024, 0)))
                .await
                .expect("non-power-of-two zstd upload");
            upload_e2e.assert_stored(&payload);
        })
        .await
        .expect("non-power-of-two zstd deadline");
    }

    #[tokio::test]
    async fn resumed_upload_replays_with_a_one_byte_budget() {
        tokio::time::timeout(Duration::from_secs(10), async {
            for compression in [Compression::Identity, Compression::Zstd] {
                let capacity = match compression {
                    Compression::Identity => 1,
                    Compression::Zstd => 256 * 1024,
                };
                let upload = CountedUpload::new(capacity, false).await;
                let payload = Bytes::from_static(b"abc");
                let digest = Digest::from_bytes(&payload);
                let name = ResourceName::upload("", "one-byte", compression, digest)
                    .expect("name")
                    .to_string();
                let prefix = upload_bytes(compression, payload.slice(..1));
                let mut client = ByteStreamClient::new(upload.channel.clone());
                client
                    .write(stream::iter([WriteRequest {
                        resource_name: name.clone(),
                        write_offset: 0,
                        finish_write: false,
                        data: prefix,
                    }]))
                    .await
                    .expect("durable first byte");
                let suffix = upload_bytes(compression, payload.slice(1..));
                client
                    .write(stream::iter(upload_requests(&name, &suffix, 1, 1)))
                    .await
                    .expect("one-byte replay and final tail");
                upload.assert_stored(&payload);
            }
        })
        .await
        .expect("one-byte replay deadline");
    }
}
