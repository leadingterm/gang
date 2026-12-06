//! The parts of a multipart upload: fixed buffers, each holding its share of the upload budget,
//! filled from plain bytes or by a compressor, sent in parallel, and reused.
//!
//! A [`PartSink`] owns every buffer it fills. It starts with the shares of the budget its upload
//! reserved up front and never waits for budget: a part that completes hands its share to the
//! next buffer, and parallelism beyond the shares it started with is taken only when
//! [`UploadBudget::try_reserve`] finds budget free.

use std::sync::Arc;

use aws_sdk_s3::types::CompletedPart;
use aws_smithy_types::byte_stream::ByteStream;
use bytes::{Buf as _, Bytes, BytesMut};
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use futures::{Stream, StreamExt as _};
use gang_aws_sdk::call_error;
use gang_cas::ZstdCompressor;
use gang_spi::PortError;

use crate::errors::AwsError;
use crate::s3_store::{MultipartAbortGuard, S3Backend, complete_multipart};
use crate::upload_budget::{MAX_ETAG_BYTES, Reservation, UploadBudget};
use gang_clock::Timestamp;

/// A part's buffer, of the part's full size and zeroed (so it costs nothing until it is written),
/// and the bytes of it written so far.
pub(crate) struct PartBuffer {
    bytes: BytesMut,
    filled: usize,
    share: Reservation,
}

impl PartBuffer {
    /// A buffer of `capacity` bytes, covered by `share`.
    pub(crate) fn new(share: Reservation, capacity: usize) -> Self {
        Self {
            bytes: BytesMut::zeroed(capacity),
            filled: 0,
            share,
        }
    }

    /// Whether the buffer has no room left.
    pub(crate) fn is_full(&self) -> bool {
        self.filled == self.bytes.len()
    }

    /// The room left, for a writer to fill and then [`Self::advance`] over.
    pub(crate) fn spare(&mut self) -> &mut [u8] {
        &mut self.bytes[self.filled..]
    }

    /// Records that the first `written` bytes of [`Self::spare`] were filled.
    pub(crate) fn advance(&mut self, written: usize) {
        self.filled += written;
    }

    /// Copies as much of the front of `source` as fits, and consumes it from `source`.
    fn take_from(&mut self, source: &mut Bytes) {
        let room = self.bytes.len() - self.filled;
        let take = room.min(source.len());
        self.bytes[self.filled..self.filled + take].copy_from_slice(&source[..take]);
        self.filled += take;
        source.advance(take);
    }

    /// The written bytes, and the share that covers them for as long as they are alive.
    pub(crate) fn into_body(mut self) -> (Bytes, Reservation) {
        self.bytes.truncate(self.filled);
        (self.bytes.freeze(), self.share)
    }
}

/// Where a multipart upload's parts go.
#[derive(Clone)]
struct MultipartTarget {
    client: aws_sdk_s3::Client,
    bucket: String,
    key: String,
    upload_id: String,
}

/// What a sink writes to, and how.
pub(crate) struct PartPlan {
    /// The object's key.
    pub(crate) key: String,
    /// Whether the object is stored zstd encoded.
    pub(crate) compressed: bool,
    /// The size of every part.
    pub(crate) part_size: usize,
    /// How many parts are sent at once.
    pub(crate) max_in_flight: usize,
    /// The most parts the upload has, which the list of completed parts is allocated for.
    pub(crate) max_parts: usize,
    /// The most a sink that never sent a part may hold and still end as [`Finished::Whole`].
    pub(crate) whole_up_to: usize,
}

/// How a sink ended.
pub(crate) enum Finished {
    /// Nothing was sent as a part, and what was written is small enough for one request.
    Whole(PartBuffer),
    /// The parts of the multipart upload, ordered by number, to complete it with.
    Parts(Vec<CompletedPart>),
}

type PartRequest = BoxFuture<'static, Result<(CompletedPart, Reservation), PortError>>;

/// The parts of one multipart upload: the one being filled, those in flight, and the shares of
/// the budget that are free for the next buffer.
pub(crate) struct PartSink {
    backend: Arc<S3Backend>,
    key: String,
    compressed: bool,
    whole_up_to: usize,
    guard: Option<MultipartAbortGuard>,
    part_size: usize,
    max_in_flight: usize,
    base_buffers: usize,
    buffers: usize,
    assembly: Option<PartBuffer>,
    free: Vec<Reservation>,
    in_flight: FuturesUnordered<PartRequest>,
    done: Vec<CompletedPart>,
    next_part_number: i32,
}

impl PartSink {
    /// A sink for the object `key`, stored zstd encoded when `compressed`, that continues with
    /// `first`, a part of `part_size` bytes as far as it was filled, and the shares in `free`, each
    /// of a part. At most `max_in_flight` parts are sent at once. The multipart upload is
    /// created when the first part is sent, or by [`Self::create`], and a sink that never sent a
    /// part ends as [`Finished::Whole`] if it holds at most `whole_up_to` bytes.
    pub(crate) fn new(
        backend: Arc<S3Backend>,
        plan: PartPlan,
        first: PartBuffer,
        free: Vec<Reservation>,
    ) -> Self {
        let PartPlan {
            key,
            compressed,
            part_size,
            max_in_flight,
            max_parts,
            whole_up_to,
        } = plan;
        Self {
            backend,
            key,
            compressed,
            whole_up_to,
            guard: None,
            part_size,
            max_in_flight: max_in_flight.max(1),
            base_buffers: 1 + free.len(),
            buffers: 1 + free.len(),
            assembly: Some(first),
            free,
            in_flight: FuturesUnordered::new(),
            done: Vec::with_capacity(max_parts),
            next_part_number: 1,
        }
    }

    /// The next item of `input`, while the parts in flight make progress.
    pub(crate) async fn next_input<S>(&mut self, input: &mut S) -> Result<Option<Bytes>, PortError>
    where
        S: Stream<Item = Result<Bytes, PortError>> + Unpin,
    {
        loop {
            tokio::select! {
                biased;
                Some(finished) = self.in_flight.next(), if !self.in_flight.is_empty() => {
                    self.landed(finished?);
                }
                item = input.next() => return item.transpose(),
            }
        }
    }

    /// Copies `chunk` into parts, sending each that fills.
    pub(crate) async fn fill(
        &mut self,
        budget: &UploadBudget,
        chunk: &mut Bytes,
    ) -> Result<(), PortError> {
        while !chunk.is_empty() {
            self.room(budget).await?.take_from(chunk);
        }
        Ok(())
    }

    /// Compresses `data` into parts, sending each that fills.
    pub(crate) async fn compress(
        &mut self,
        budget: &UploadBudget,
        compressor: &mut ZstdCompressor,
        mut data: &[u8],
    ) -> Result<(), PortError> {
        while !data.is_empty() {
            let part = self.room(budget).await?;
            let written = compressor.compress(&mut data, part.spare())?;
            part.advance(written);
        }
        Ok(())
    }

    /// Writes the end of the compressed frame into parts.
    pub(crate) async fn finish_compressor(
        &mut self,
        budget: &UploadBudget,
        compressor: &mut ZstdCompressor,
    ) -> Result<(), PortError> {
        loop {
            let part = self.room(budget).await?;
            let (written, complete) = compressor.finish(part.spare())?;
            part.advance(written);
            if complete {
                return Ok(());
            }
        }
    }

    /// The part under assembly, which has room: a full one is sent first and replaced.
    async fn room(&mut self, budget: &UploadBudget) -> Result<&mut PartBuffer, PortError> {
        if self.assembly.as_ref().is_none_or(PartBuffer::is_full) {
            if let Some(full) = self.assembly.take() {
                self.send(full).await?;
            }
            self.assembly = Some(self.next_buffer(budget).await?);
        }
        self.assembly
            .as_mut()
            .ok_or_else(|| PortError::backend(std::io::Error::other("no part under assembly")))
    }

    /// Creates the multipart upload now, if it does not exist yet.
    pub(crate) async fn create(&mut self) -> Result<(), PortError> {
        self.ensure_created().await.map(drop)
    }

    async fn ensure_created(&mut self) -> Result<MultipartTarget, PortError> {
        if self.guard.is_none() {
            self.guard = Some(
                MultipartAbortGuard::create(&self.backend, self.key.clone(), self.compressed)
                    .await?,
            );
        }
        let guard = self
            .guard
            .as_ref()
            .ok_or_else(|| PortError::backend(std::io::Error::other("no multipart upload")))?;
        Ok(MultipartTarget {
            client: guard.client.clone(),
            bucket: self.backend.bucket().to_owned(),
            key: guard.key.clone(),
            upload_id: guard.upload_id.clone(),
        })
    }

    /// Starts sending `part`, once fewer than `max_in_flight` parts are in flight.
    async fn send(&mut self, part: PartBuffer) -> Result<(), PortError> {
        let target = self.ensure_created().await?;
        while self.in_flight.len() >= self.max_in_flight {
            let Some(finished) = self.in_flight.next().await else {
                break;
            };
            self.landed(finished?);
        }
        let number = self.next_part_number;
        self.next_part_number = number.checked_add(1).ok_or_else(|| {
            PortError::backend(std::io::Error::other("multipart part count overflow"))
        })?;
        let (body, share) = part.into_body();
        self.in_flight
            .push(Box::pin(upload_part(target, number, body, share)));
        Ok(())
    }

    /// A buffer for the next part: a free share, else more parallelism if the budget has it free
    /// now, else the share of a part in flight when it completes. The sink holds a share per
    /// buffer of its own, so one of them is always free or in flight; it never waits for budget.
    /// A buffer is asked for only after the previous part was sent, which waited for fewer than
    /// `max_in_flight` parts to be in flight, so the sink never holds more than `max_in_flight`
    /// parts and the one under assembly.
    async fn next_buffer(&mut self, budget: &UploadBudget) -> Result<PartBuffer, PortError> {
        let size = u64::try_from(self.part_size).unwrap_or(u64::MAX);
        loop {
            if let Some(share) = self.free.pop() {
                return Ok(PartBuffer::new(share, self.part_size));
            }
            if let Some(share) = budget.try_reserve(size) {
                self.buffers += 1;
                return Ok(PartBuffer::new(share, self.part_size));
            }
            let Some(finished) = self.in_flight.next().await else {
                return Err(PortError::backend(std::io::Error::other(
                    "a multipart upload ran out of part buffers",
                )));
            };
            self.landed(finished?);
        }
    }

    /// Takes in a part that completed. Its share goes to the next buffer, unless the sink holds
    /// more buffers than it started with, which were taken only because the budget was free.
    fn landed(&mut self, (part, share): (CompletedPart, Reservation)) {
        self.done.push(part);
        if self.buffers > self.base_buffers {
            self.buffers -= 1;
        } else {
            self.free.push(share);
        }
    }

    /// Sends the last part, waits for every part and returns them, ordered by number, or the
    /// whole upload as one buffer when it was small enough and no part was sent.
    pub(crate) async fn finish(&mut self) -> Result<Finished, PortError> {
        if let Some(last) = self.assembly.take() {
            if self.guard.is_none() && last.filled <= self.whole_up_to {
                return Ok(Finished::Whole(last));
            }
            if last.filled > 0 || self.next_part_number == 1 {
                self.send(last).await?;
            }
        }
        while let Some(finished) = self.in_flight.next().await {
            self.landed(finished?);
        }
        let mut parts = std::mem::take(&mut self.done);
        parts.sort_unstable_by_key(CompletedPart::part_number);
        Ok(Finished::Parts(parts))
    }

    /// Completes the multipart upload with `parts`, returning the object's expiration.
    pub(crate) async fn complete(
        &mut self,
        parts: Vec<CompletedPart>,
    ) -> Result<Option<Timestamp>, PortError> {
        let Some(guard) = &mut self.guard else {
            return Err(PortError::backend(std::io::Error::other(
                "no multipart upload to complete",
            )));
        };
        let expiration = complete_multipart(
            &guard.client,
            self.backend.bucket(),
            &guard.key,
            &guard.upload_id,
            parts,
        )
        .await?;
        guard.armed = false;
        Ok(expiration)
    }

    /// Aborts the multipart upload, if there is one.
    pub(crate) async fn abort(&mut self) {
        if let Some(guard) = &mut self.guard {
            guard.abort().await;
        }
    }
}

/// Sends one part, and hands back the share that covered it.
async fn upload_part(
    target: MultipartTarget,
    part_number: i32,
    body: Bytes,
    share: Reservation,
) -> Result<(CompletedPart, Reservation), PortError> {
    let content_length = i64::try_from(body.len()).unwrap_or(i64::MAX);
    let output = target
        .client
        .upload_part()
        .bucket(&target.bucket)
        .key(&target.key)
        .upload_id(&target.upload_id)
        .part_number(part_number)
        .content_length(content_length)
        .body(ByteStream::from(body))
        .send()
        .await
        .map_err(|err| PortError::from(AwsError::from(call_error("UploadPart", err))))?;
    let e_tag = output.e_tag();
    if let Some(tag) = e_tag
        && tag.len() > MAX_ETAG_BYTES
    {
        return Err(AwsError::OversizedEntityTag {
            operation: "UploadPart",
            length: tag.len(),
            maximum: MAX_ETAG_BYTES,
        }
        .into());
    }
    let part = CompletedPart::builder()
        .part_number(part_number)
        .set_e_tag(e_tag.map(str::to_owned))
        .build();
    Ok((part, share))
}
