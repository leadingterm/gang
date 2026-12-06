//! The one budget for every buffer an S3 upload allocates, and what each upload path holds.

use std::sync::Arc;

use futures::stream::FuturesUnordered;
use futures::{Stream, StreamExt as _};
use gang_cas::{MAX_CHUNK_SIZE, MIN_CHUNK_SIZE, zstd_bound};
use gang_spi::PortError;
use gang_types::NonZeroBytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::S3Tuning;
use crate::errors::AwsError;
use crate::s3_chunks::MAX_MANIFEST;

/// Bytes one budget permit stands for. A multipart part reaches 5 GiB, beyond the `u32` permit
/// count of one semaphore acquisition, so the budget is counted in units.
const BUDGET_UNIT: u64 = 1024;

/// `BytesMut` doubles its capacity when it grows, so a buffer built by appending holds up to twice
/// its length.
const GROWTH_FACTOR: u64 = 2;

/// What the libzstd context of a one-shot compression of up to a few MiB holds (level
/// `DEFAULT_ZSTD_LEVEL`): hash and chain tables and block buffers. Pinned by a test against the
/// context's own size.
pub(crate) const ONE_SHOT_ZSTD_CONTEXT: u64 = 2 * 1024 * 1024;

/// What a streaming compressor holds for the life of its stream: the context, its window and its
/// input and output blocks. Pinned by a test against the context's own size.
pub(crate) const STREAM_ZSTD_CONTEXT: u64 = 4 * 1024 * 1024;

/// Bytes of one manifest entry on the wire (`s3_chunks`): a digest and its size.
const MANIFEST_ENTRY_WIRE_BYTES: u64 = 36;

/// Bytes of a `Digest` in the manifest vector, which doubles as it grows.
const MANIFEST_VEC_ENTRY_BYTES: u64 = 2 * 40;

/// Bytes of one `HashSet<Digest>` bucket: a digest and a control byte.
const UNIQUE_SET_BUCKET_BYTES: u64 = 40 + 1;

/// Bytes of one bucket of the chunk freshness map: a digest, two optional timestamps and a
/// control byte.
const FRESHNESS_MAP_BUCKET_BYTES: u64 = 40 + 2 * 16 + 1;

/// The bytes an upload holds in buffers it allocates, across all uploads at once. Every path takes
/// what it holds from here before it allocates, and waits when the budget is spent, so the budget
/// bounds memory, not the throughput of one upload.
///
/// Deadlock freedom: an upload takes one reservation before it allocates and waits for nothing
/// else while holding it, except for the next part of a multipart upload, which it takes only
/// while parts of its own are in flight and will release their share.
#[derive(Debug)]
pub(crate) struct UploadBudget {
    permits: Arc<Semaphore>,
    capacity: u64,
}

/// A share of the [`UploadBudget`], returned when dropped.
#[derive(Debug)]
pub(crate) struct Reservation {
    permit: OwnedSemaphorePermit,
}

impl Reservation {
    /// Takes `bytes` out of this reservation as a reservation of their own, so that what an upload
    /// keeps holding is released apart from what it needs only for a while. `None` when the
    /// reservation is smaller.
    pub(crate) fn take(&mut self, bytes: u64) -> Option<Self> {
        let units = usize::try_from(bytes.div_ceil(BUDGET_UNIT)).unwrap_or(usize::MAX);
        self.permit.split(units).map(|permit| Self { permit })
    }
}

impl UploadBudget {
    /// A budget of `capacity` bytes, rounded up to a budget unit.
    pub(crate) fn new(capacity: NonZeroBytes) -> Self {
        let units = capacity.as_u64().div_ceil(BUDGET_UNIT);
        Self {
            permits: Arc::new(Semaphore::new(
                usize::try_from(units).unwrap_or(Semaphore::MAX_PERMITS),
            )),
            capacity: capacity.as_u64(),
        }
    }

    /// Takes `bytes` of the budget, waiting until they are free.
    ///
    /// # Errors
    ///
    /// [`AwsError::UploadBuffer`] when `bytes` exceed the whole budget, which no wait could satisfy.
    pub(crate) async fn reserve(&self, bytes: u64) -> Result<Reservation, PortError> {
        let units = self.fit(bytes)?;
        let permit = Arc::clone(&self.permits)
            .acquire_many_owned(units)
            .await
            .map_err(PortError::backend)?;
        Ok(Reservation { permit })
    }

    /// Takes `bytes` of the budget while driving `in_flight`, the caller's own work, whose
    /// completion releases the budget the caller waits for. Results that finish meanwhile are
    /// appended to `completed`.
    ///
    /// # Errors
    ///
    /// As [`UploadBudget::reserve`], and the error of any `in_flight` item that fails.
    pub(crate) async fn reserve_driving<F, T>(
        &self,
        bytes: u64,
        in_flight: &mut FuturesUnordered<F>,
        completed: &mut Vec<T>,
    ) -> Result<Reservation, PortError>
    where
        F: Future<Output = Result<T, PortError>>,
    {
        let units = self.fit(bytes)?;
        let acquire = Arc::clone(&self.permits).acquire_many_owned(units);
        tokio::pin!(acquire);
        loop {
            tokio::select! {
                biased;
                Some(done) = in_flight.next(), if !in_flight.is_empty() => completed.push(done?),
                permit = &mut acquire => {
                    return permit.map(|permit| Reservation { permit }).map_err(PortError::backend);
                }
            }
        }
    }

    /// Checks that `bytes` can ever be reserved, and returns them in budget units.
    ///
    /// # Errors
    ///
    /// [`AwsError::UploadBuffer`] when `bytes` exceed the whole budget.
    pub(crate) fn fit(&self, bytes: u64) -> Result<u32, PortError> {
        if bytes > self.capacity {
            return Err(AwsError::UploadBuffer {
                required: bytes,
                budget: self.capacity,
            }
            .into());
        }
        Ok(u32::try_from(bytes.div_ceil(BUDGET_UNIT)).unwrap_or(u32::MAX))
    }

    /// The bytes not reserved.
    #[cfg(test)]
    pub(crate) fn available(&self) -> u64 {
        u64::try_from(self.permits.available_permits())
            .unwrap_or(u64::MAX)
            .saturating_mul(BUDGET_UNIT)
    }
}

/// Waits for the next item of `input` while polling `in_flight`, the caller's own work, because
/// it only progresses when polled and the budget it holds is released when it finishes. Results
/// that finish meanwhile are appended to `completed`.
///
/// # Errors
///
/// The error of `input`, or of any `in_flight` item that fails.
pub(crate) async fn next_driving<S, F, T, B>(
    input: &mut S,
    in_flight: &mut FuturesUnordered<F>,
    completed: &mut Vec<T>,
) -> Result<Option<B>, PortError>
where
    S: Stream<Item = Result<B, PortError>> + Unpin,
    F: Future<Output = Result<T, PortError>>,
{
    loop {
        tokio::select! {
            biased;
            Some(done) = in_flight.next(), if !in_flight.is_empty() => completed.push(done?),
            item = input.next() => return item.transpose(),
        }
    }
}

/// What each upload path holds, derived from the blob and the tuning. The one place the buffers
/// of an upload are sized.
#[derive(Debug, Clone, Copy)]
pub(crate) struct UploadSizes {
    /// `single_put_max`: the largest blob uploaded in one request, and the sample of a compressed
    /// upload.
    pub(crate) single_put_max: u64,
    /// Concurrent chunk uploads and multipart parts per upload.
    pub(crate) concurrency: u64,
    /// Whether new objects are zstd compressed.
    pub(crate) compressed: bool,
}

impl UploadSizes {
    /// The sizes `tuning` implies for objects stored with the given compression.
    pub(crate) fn new(tuning: &S3Tuning, compressed: bool) -> Self {
        Self {
            single_put_max: tuning.single_put_max.as_u64(),
            concurrency: u64::from(tuning.multipart_max_concurrent_uploads.get()),
            compressed,
        }
    }

    /// The zstd copy and context an upload of `len` bytes holds beside the bytes themselves: the
    /// frame buffer, which zstd sizes to the worst case up front, and the context.
    fn encoded(self, len: u64) -> u64 {
        if self.compressed {
            zstd_bound(len).saturating_add(ONE_SHOT_ZSTD_CONTEXT)
        } else {
            0
        }
    }

    /// A blob uploaded in one request: its bytes, and the compressed copy made before the
    /// smaller of the two is chosen.
    pub(crate) fn single(self, len: u64) -> u64 {
        len.saturating_add(self.encoded(len))
    }

    /// What a blob of `len` bytes written as chunks keeps besides its buffers: the manifest, the
    /// set of chunks seen, the map of their freshness and the encoded manifest. A blob has at most
    /// one chunk per `MIN_CHUNK_SIZE`, and a manifest at most `MAX_MANIFEST` bytes of entries.
    fn chunk_bookkeeping(len: u64) -> u64 {
        let entries = len
            .div_ceil(MIN_CHUNK_SIZE as u64)
            .saturating_add(1)
            .min(MAX_MANIFEST as u64 / MANIFEST_ENTRY_WIRE_BYTES);
        // hashbrown allocates the next power of two of eight sevenths of the entries.
        let buckets = (entries.saturating_mul(8) / 7)
            .checked_next_power_of_two()
            .unwrap_or(u64::MAX);
        let manifest = entries
            .saturating_mul(MANIFEST_ENTRY_WIRE_BYTES)
            .saturating_add(20);
        entries
            .saturating_mul(MANIFEST_VEC_ENTRY_BYTES)
            .saturating_add(buckets.saturating_mul(UNIQUE_SET_BUCKET_BYTES))
            .saturating_add(buckets.saturating_mul(FRESHNESS_MAP_BUCKET_BYTES))
            .saturating_add(manifest)
    }

    /// A blob of `len` bytes written through content-defined chunks: the chunker's buffer, the
    /// chunks awaiting upload with their compressed copies and contexts, and the bookkeeping of
    /// the manifest. Chunks are disjoint pieces of the blob, so what is pending never exceeds the
    /// blob or `concurrency` maximal chunks.
    pub(crate) fn chunked(self, len: u64) -> u64 {
        let chunk = MAX_CHUNK_SIZE as u64;
        // The last chunk is queued without waiting for a slot, so one more than `concurrency`.
        let queued = len.div_ceil(chunk).min(self.concurrency.saturating_add(1));
        let pending = len.min(queued.saturating_mul(chunk));
        let chunker = GROWTH_FACTOR.saturating_mul(len.min(chunk));
        let copies = queued.saturating_mul(self.encoded(len.min(chunk)));
        chunker
            .saturating_add(GROWTH_FACTOR.saturating_mul(pending))
            .saturating_add(copies)
            .saturating_add(Self::chunk_bookkeeping(len))
    }

    /// A blob that is sampled, then compressed into multipart parts, while the first of its
    /// compressed bytes are made: the first part's buffer of `encoded_part` bytes, the streaming
    /// compressor, which lives as long as the upload, and the sample, a buffer of `plain_part`
    /// bytes that the compressor reads and whose compressed output, at most its bound, is the
    /// first chunk the upload copies into parts. The reservation becomes the first part's share
    /// of the budget, the compressor's share, which is kept, and the rest, which is released
    /// once the first chunk is copied.
    pub(crate) fn sampled(plain_part: u64, encoded_part: u64) -> u64 {
        encoded_part
            .saturating_add(STREAM_ZSTD_CONTEXT)
            .saturating_add(plain_part)
            .saturating_add(zstd_bound(plain_part))
    }

    /// The largest share any upload path asks for at once, whatever the blob: what
    /// `upload_buffer_bytes` must at least fund. A blob of the small-blob cache's size is a
    /// single request, which sampled uploads exceed, and a single request never exceeds them.
    pub(crate) fn largest(self) -> u64 {
        self.chunked(u64::MAX)
            .max(Self::sampled(self.single_put_max, self.single_put_max))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::stream::FuturesUnordered;
    use gang_testkit::TestResult;
    use gang_types::NonZeroBytes;

    use super::*;

    const MIB: u64 = 1024 * 1024;

    fn budget(mib: u64) -> UploadBudget {
        UploadBudget::new(NonZeroBytes::mib(mib))
    }

    #[tokio::test]
    async fn a_reservation_takes_its_bytes_and_gives_them_back() -> TestResult {
        let budget = budget(8);
        let held = budget.reserve(3 * MIB).await?;
        assert_eq!(budget.available(), 5 * MIB);
        drop(held);
        assert_eq!(budget.available(), 8 * MIB);
        Ok(())
    }

    #[tokio::test]
    async fn a_reservation_beyond_the_whole_budget_is_refused_not_awaited() -> TestResult {
        let budget = budget(8);
        let error = budget.reserve(8 * MIB + 1).await.expect_err("too large");
        assert!(matches!(error, PortError::Config(_)), "{error:?}");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_reservation_waits_for_the_budget_another_upload_holds() -> TestResult {
        let budget = Arc::new(budget(8));
        let held = budget.reserve(6 * MIB).await?;
        let waiting = tokio::spawn({
            let budget = Arc::clone(&budget);
            async move { budget.reserve(4 * MIB).await.map(drop) }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!waiting.is_finished(), "the budget is spent");
        drop(held);
        waiting.await??;
        assert_eq!(budget.available(), 8 * MIB);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn driving_in_flight_work_releases_the_budget_it_waits_for() -> TestResult {
        let budget = budget(8);
        let part = budget.reserve(8 * MIB).await?;
        let mut in_flight = FuturesUnordered::new();
        in_flight.push(async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            drop(part);
            Ok::<_, PortError>(7_u32)
        });
        let mut completed = Vec::new();
        let next = budget
            .reserve_driving(MIB, &mut in_flight, &mut completed)
            .await?;
        assert_eq!(budget.available(), 7 * MIB);
        assert_eq!(completed, [7], "the finished part is collected, not lost");
        drop(next);
        Ok(())
    }

    /// Values worked out by hand from the sizes of the structures, independent of the code.
    #[test]
    fn what_each_path_holds_follows_from_the_blob_and_the_tuning() {
        let sizes = UploadSizes {
            single_put_max: 5 * MIB,
            concurrency: 10,
            compressed: false,
        };
        assert_eq!(sizes.single(MIB), MIB);
        // 2 MiB chunker buffer grown by doubling, and 2 x 11 maximal chunks pending, and the
        // bookkeeping of a manifest of the most entries 4 MiB holds, worked out by hand: 116 508
        // entries of 80 B in the vector, 262 144 buckets of 41 B in the set and 73 B in the map,
        // and 116 508 x 36 + 20 B of encoded manifest.
        let manifest = 9_320_640 + 10_747_904 + 19_136_512 + 4_194_308;
        assert_eq!(
            sizes.chunked(u64::MAX),
            2 * 2 * MIB + 2 * 11 * 2 * MIB + manifest
        );
        // A 1 MiB blob holds its chunker, one chunk twice, and 9 entries in 16 buckets: 720 B,
        // 656 B, 1 168 B and 344 B.
        assert_eq!(
            sizes.chunked(MIB),
            2 * MIB + 2 * MIB + 720 + 656 + 1_168 + 344
        );
        let compressed = UploadSizes {
            compressed: true,
            ..sizes
        };
        // 5 MiB, its zstd bound of 5 MiB + 20 KiB, and the 2 MiB one-shot context.
        assert_eq!(
            compressed.single(5 * MIB),
            5 * MIB + (5 * MIB + 20 * 1024) + 2 * MIB
        );
        assert!(compressed.chunked(u64::MAX) > sizes.chunked(u64::MAX));
    }

    #[test]
    fn the_largest_share_is_the_largest_path() {
        for (single_put_max, concurrency) in
            [(5 * MIB, 1), (5 * MIB, 10), (64 * MIB, 4), (1024 * MIB, 1)]
        {
            let sizes = UploadSizes {
                single_put_max,
                concurrency,
                compressed: true,
            };
            let largest = sizes.largest();
            // A small blob is at most one request of `single_put_max`, held with its copy.
            for small in [1, 4096, 256 * 1024, single_put_max] {
                let small = small.min(single_put_max);
                for path in [
                    sizes.single(single_put_max),
                    sizes.single(small).saturating_add(small),
                    sizes.chunked(u64::MAX),
                    UploadSizes::sampled(single_put_max, single_put_max),
                ] {
                    assert!(largest >= path, "{largest} < {path} for {sizes:?}");
                }
            }
        }
    }

    /// The contexts the sizes assume, against libzstd's own account of what a context holds after
    /// it has compressed more than its window: one-shot, and streaming.
    #[test]
    fn the_zstd_contexts_are_within_what_the_sizes_assume() -> gang_testkit::TestResult {
        use zstd::zstd_safe::{CCtx, CParameter, InBuffer, OutBuffer, zstd_sys::ZSTD_EndDirective};

        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let input: Vec<u8> = (0..16 * 1024 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect();
        let level = gang_cas::DEFAULT_ZSTD_LEVEL;
        let failed = |code: usize| zstd::zstd_safe::get_error_name(code).to_owned();

        let mut one_shot = CCtx::create();
        one_shot
            .set_parameter(CParameter::CompressionLevel(level))
            .map_err(failed)?;
        let mut out = vec![0_u8; usize::try_from(zstd_bound(input.len() as u64))?];
        one_shot.compress2(&mut out, &input).map_err(failed)?;
        assert!(
            (one_shot.sizeof() as u64) <= ONE_SHOT_ZSTD_CONTEXT,
            "a one-shot context holds {} B",
            one_shot.sizeof()
        );

        let mut streaming = CCtx::create();
        streaming
            .set_parameter(CParameter::CompressionLevel(level))
            .map_err(failed)?;
        let mut input_buffer = InBuffer::around(&input);
        while input_buffer.pos < input.len() {
            let mut output = OutBuffer::around(&mut out[..64 * 1024]);
            streaming
                .compress_stream2(
                    &mut output,
                    &mut input_buffer,
                    ZSTD_EndDirective::ZSTD_e_continue,
                )
                .map_err(failed)?;
        }
        assert!(
            (streaming.sizeof() as u64) <= STREAM_ZSTD_CONTEXT,
            "a streaming context holds {} B",
            streaming.sizeof()
        );
        Ok(())
    }
}
