//! The one budget for every buffer an S3 upload allocates, and what each upload path holds.

use std::sync::Arc;

use futures::stream::FuturesUnordered;
use futures::{Stream, StreamExt as _};
use gang_cas::{MAX_CHUNK_SIZE, zstd_bound};
use gang_spi::PortError;
use gang_types::NonZeroBytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::S3Tuning;
use crate::errors::AwsError;

/// Bytes one budget permit stands for. A multipart part reaches 5 GiB, beyond the `u32` permit
/// count of one semaphore acquisition, so the budget is counted in units.
const BUDGET_UNIT: u64 = 1024;

/// `BytesMut` doubles its capacity when it grows, so a buffer built by appending holds up to twice
/// its length.
const GROWTH_FACTOR: u64 = 2;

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
    /// Returns everything above `bytes` to the budget, so a reservation made for the largest
    /// thing an upload might hold becomes the share of what it ends up holding. Does nothing when
    /// the reservation is not larger.
    pub(crate) fn shrink_to(&mut self, bytes: u64) {
        let wanted = usize::try_from(bytes.div_ceil(BUDGET_UNIT)).unwrap_or(usize::MAX);
        let excess = self.permit.num_permits().saturating_sub(wanted);
        if excess > 0 {
            drop(self.permit.split(excess));
        }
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

    /// The zstd copy an upload of `len` bytes holds beside the bytes themselves: its allocation,
    /// which zstd sizes to the worst case up front.
    fn encoded(self, len: u64) -> u64 {
        if self.compressed { zstd_bound(len) } else { 0 }
    }

    /// A blob uploaded in one request: its bytes, and the compressed copy made before the
    /// smaller of the two is chosen.
    pub(crate) fn single(self, len: u64) -> u64 {
        len.saturating_add(self.encoded(len))
    }

    /// A blob of `len` bytes written through content-defined chunks: the chunker's buffer, the
    /// chunks awaiting upload, and their compressed copies. Chunks are disjoint pieces of the
    /// blob, so what is pending never exceeds the blob or `concurrency` maximal chunks.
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
    }

    /// A blob that is sampled, then compressed into multipart parts. While the sample is
    /// compressed the upload holds its buffer, `plain_part` bytes so that it can become the first
    /// part, and the compressed frame as it is collected, which grows by doubling, and the first
    /// compressed part of `encoded_part` bytes. The reservation becomes the first part's share
    /// of the budget.
    pub(crate) fn sampled(self, plain_part: u64, encoded_part: u64) -> u64 {
        plain_part
            .saturating_add(encoded_part)
            .saturating_add(GROWTH_FACTOR.saturating_mul(self.single_put_max))
    }

    /// The largest share any upload path asks for at once, whatever the blob: what `upload_buffer_bytes`
    /// must at least fund.
    pub(crate) fn largest(self, small_blob_max: u64) -> u64 {
        let small = small_blob_max.min(self.single_put_max);
        let small = self.single(small).saturating_add(small);
        self.single(self.single_put_max)
            .max(small)
            .max(self.chunked(u64::MAX))
            .max(self.sampled(self.single_put_max, self.single_put_max))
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
        // 2 MiB chunker buffer grown by doubling, and 2 x 11 maximal chunks pending.
        assert_eq!(sizes.chunked(u64::MAX), 2 * 2 * MIB + 2 * 11 * 2 * MIB);
        assert_eq!(
            sizes.chunked(MIB),
            2 * MIB + 2 * MIB,
            "a 1 MiB blob holds 1 MiB chunks"
        );
        let compressed = UploadSizes {
            compressed: true,
            ..sizes
        };
        assert!(
            compressed.single(5 * MIB) > 10 * MIB,
            "raw bytes and the zstd bound"
        );
        assert!(
            compressed.single(5 * MIB) < 10 * MIB + MIB,
            "the bound is within 1 MiB"
        );
        assert!(compressed.chunked(u64::MAX) > sizes.chunked(u64::MAX));
    }

    #[test]
    fn the_largest_share_is_the_largest_path() {
        let sizes = UploadSizes {
            single_put_max: 5 * MIB,
            concurrency: 10,
            compressed: true,
        };
        let largest = sizes.largest(256 * 1024);
        for path in [
            sizes.single(5 * MIB),
            sizes.chunked(u64::MAX),
            sizes.sampled(5 * MIB, 5 * MIB),
        ] {
            assert!(largest >= path, "{largest} < {path}");
        }
        let small = 256 * 1024;
        assert!(largest >= small + sizes.single(small));
    }
}
