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
use crate::s3_store::{MAX_MULTIPART_PART_BYTES, MAX_MULTIPART_PARTS};

/// Bytes one budget permit stands for. A multipart part reaches 5 GiB, beyond the `u32` permit
/// count of one semaphore acquisition, so the budget is counted in units.
pub(crate) const BUDGET_UNIT: u64 = 1024;

/// `bytes` rounded up to a whole number of budget units. Parts and every share an upload splits
/// its reservation into are whole units, so that the shares add up to the reservation exactly.
pub(crate) const fn whole_units(bytes: u64) -> u64 {
    bytes.div_ceil(BUDGET_UNIT).saturating_mul(BUDGET_UNIT)
}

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

/// Bytes of a `Digest` in the manifest vector, which is allocated for the most entries up front.
const MANIFEST_VEC_ENTRY_BYTES: u64 = 40;

/// Bytes of one `HashSet<Digest>` bucket: a digest and a control byte.
const UNIQUE_SET_BUCKET_BYTES: u64 = 40 + 1;

/// The longest entity tag of a part this controller takes. AWS returns 34 characters (a quoted MD5
/// digest); S3-compatible servers return the same or a little more, and nothing documented
/// returns more than a quoted SHA-512 hex digest, 130 characters. A longer one is a malformed
/// response, which makes the charge below a bound on every endpoint.
pub(crate) const MAX_ETAG_BYTES: usize = 130;

/// What the allocator adds to a small allocation.
const ALLOCATION_OVERHEAD_BYTES: usize = 16;

/// What one entry of the list of completed parts holds: the `CompletedPart`, and the entity tag
/// S3 returns, at its longest.
pub(crate) const COMPLETED_PART_BYTES: u64 = (size_of::<aws_sdk_s3::types::CompletedPart>()
    + MAX_ETAG_BYTES
    + ALLOCATION_OVERHEAD_BYTES) as u64;

/// Bytes of one bucket of the chunk freshness map: a digest, two optional timestamps and a
/// control byte.
const FRESHNESS_MAP_BUCKET_BYTES: u64 = 40 + 2 * 16 + 1;

/// The bytes an upload holds in buffers it allocates, across all uploads at once. Every path takes
/// what it holds from here before it allocates, and waits when the budget is spent, so the budget
/// bounds memory, not the throughput of one upload.
///
/// Deadlock freedom, by construction: an upload takes one reservation before it allocates, and
/// after that never waits for budget again. A multipart upload waits only for its own parts in
/// flight, whose slots it reuses for the parts that follow, and takes more parallelism only
/// from what [`UploadBudget::try_reserve`] finds free. Uploads that wait for their reservation
/// hold nothing, so whoever holds budget runs to the end and gives it back.
#[derive(Debug)]
pub(crate) struct UploadBudget {
    permits: Arc<Semaphore>,
    capacity: u64,
    units: u32,
}

/// A share of the [`UploadBudget`], returned when dropped.
#[derive(Debug)]
pub(crate) struct Reservation {
    _permit: OwnedSemaphorePermit,
}

impl UploadBudget {
    /// A budget of `capacity` bytes, rounded up to a budget unit.
    pub(crate) fn new(capacity: NonZeroBytes) -> Self {
        let units = u32::try_from(capacity.as_u64().div_ceil(BUDGET_UNIT)).unwrap_or(u32::MAX);
        Self {
            permits: Arc::new(Semaphore::new(
                usize::try_from(units).unwrap_or(Semaphore::MAX_PERMITS),
            )),
            capacity: capacity.as_u64(),
            units,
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
        Ok(Reservation { _permit: permit })
    }

    /// Takes the shares of `sizes`, each rounded up to whole units once, as one reservation
    /// that is exactly their sum, waiting until it is free. The shares come back in the order of
    /// `sizes`, each its own reservation, so that what the shares cover and what was reserved
    /// cannot differ.
    ///
    /// # Errors
    ///
    /// [`AwsError::UploadBuffer`] when the shares together exceed the whole budget.
    pub(crate) async fn reserve_shares<const N: usize>(
        &self,
        sizes: [u64; N],
    ) -> Result<[Reservation; N], PortError> {
        let units = sizes.map(|bytes| whole_units(bytes) / BUDGET_UNIT);
        let total = units
            .iter()
            .fold(0_u64, |sum, each| sum.saturating_add(*each));
        let mut permit = Arc::clone(&self.permits)
            .acquire_many_owned(self.fit(total.saturating_mul(BUDGET_UNIT))?)
            .await
            .map_err(PortError::backend)?;
        let mut shares = Vec::with_capacity(N);
        for each in units {
            let share = permit.split(usize::try_from(each).unwrap_or(usize::MAX));
            shares.push(Reservation {
                _permit: share.ok_or_else(share_mismatch)?,
            });
        }
        shares.try_into().map_err(|_| share_mismatch())
    }

    /// Takes `bytes` of the budget if they are free now, without waiting.
    pub(crate) fn try_reserve(&self, bytes: u64) -> Option<Reservation> {
        let units = self.fit(bytes).ok()?;
        Arc::clone(&self.permits)
            .try_acquire_many_owned(units)
            .ok()
            .map(|permit| Reservation { _permit: permit })
    }

    /// Checks that `bytes` can ever be reserved, and returns them in budget units.
    ///
    /// # Errors
    ///
    /// [`AwsError::UploadBuffer`] when `bytes` exceed the whole budget.
    pub(crate) fn fit(&self, bytes: u64) -> Result<u32, PortError> {
        let units = bytes.div_ceil(BUDGET_UNIT);
        match u32::try_from(units) {
            Ok(units) if units <= self.units => Ok(units),
            _ => Err(AwsError::UploadBuffer {
                required: bytes,
                budget: self.capacity,
            }
            .into()),
        }
    }

    /// The bytes not reserved.
    #[cfg(test)]
    pub(crate) fn available(&self) -> u64 {
        u64::try_from(self.permits.available_permits())
            .unwrap_or(u64::MAX)
            .saturating_mul(BUDGET_UNIT)
    }
}

fn share_mismatch() -> PortError {
    PortError::backend(std::io::Error::other(
        "the shares of an upload reservation do not add up to it",
    ))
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
        let entries = Self::chunk_entries(len);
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

    /// The most chunks, and so manifest entries, a blob of `len` bytes has: one per
    /// `MIN_CHUNK_SIZE` and one more, and at most what a manifest holds. The manifest, the set of
    /// chunks seen and the map of their freshness are allocated for exactly this many.
    pub(crate) fn chunk_entries(len: u64) -> u64 {
        len.div_ceil(MIN_CHUNK_SIZE as u64)
            .saturating_add(1)
            .min(MAX_MANIFEST as u64 / MANIFEST_ENTRY_WIRE_BYTES)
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

    /// The size of the parts of a multipart upload of `size` bytes: the smallest that keeps the
    /// upload within S3's part count, at least `single_put_max`, S3's minimum part size, and at
    /// most S3's maximum. Compressed parts hold what zstd can make of `size` bytes at worst.
    pub(crate) fn part_size(self, size: u64, compressed: bool) -> u64 {
        let encoded_bound = if compressed { zstd_bound(size) } else { size };
        whole_units(
            encoded_bound
                .div_ceil(MAX_MULTIPART_PARTS)
                .max(self.single_put_max)
                .min(MAX_MULTIPART_PART_BYTES),
        )
    }

    /// The most parts an upload of `size` bytes has: S3 takes at most `MAX_MULTIPART_PARTS`.
    pub(crate) fn parts(self, size: u64, compressed: bool) -> u64 {
        let part = self.part_size(size, compressed).max(1);
        let encoded = if compressed { zstd_bound(size) } else { size };
        encoded.div_ceil(part).clamp(1, MAX_MULTIPART_PARTS)
    }

    /// The most parts a sampled upload of `size` bytes has, whether its sample compresses (its
    /// parts are compressed, and fewer) or not (they are plain, and may be one more).
    pub(crate) fn sampled_parts(self, size: u64) -> u64 {
        self.parts(size, false).max(self.parts(size, true))
    }

    /// What the list of `parts` completed parts is charged.
    pub(crate) const fn part_list(parts: u64) -> u64 {
        parts.saturating_mul(COMPLETED_PART_BYTES)
    }

    /// The shares of a blob of `size` bytes uploaded in parts as it is: the part being filled,
    /// the part being sent, and the list of completed parts.
    pub(crate) fn multipart_shares(self, size: u64) -> [u64; 3] {
        Self::multipart_shares_of(
            self.part_size(size, false),
            Self::part_list(self.parts(size, false)),
        )
    }

    fn multipart_shares_of(part: u64, list: u64) -> [u64; 3] {
        [part, part, list]
    }

    /// The shares of a blob of `size` bytes that is sampled, then compressed into multipart
    /// parts, in this order: the sample's buffer, the streaming compressor, which lives as long
    /// as the upload, two parts, the one being filled and the one that follows it (which the
    /// compressed sample may overflow into before any part is in flight), and the list of
    /// completed parts. The compressor writes straight into the parts, so nothing else is held;
    /// while the sample is judged, a one-shot context and a frame of its bound fit in what the
    /// parts and the compressor will hold, because `single_put_max` is at least 5 MiB. The
    /// sample's share is released once it is compressed, and the rest is the upload's for good:
    /// the upload never waits for budget again. If the sample does not compress, the parts are
    /// plain, no larger than these and possibly one more in number, which the list allows for.
    pub(crate) fn sampled_shares(self, size: u64) -> [u64; 5] {
        self.sampled_shares_of(
            self.part_size(size, true),
            Self::part_list(self.sampled_parts(size)),
        )
    }

    fn sampled_shares_of(self, part: u64, list: u64) -> [u64; 5] {
        [self.single_put_max, STREAM_ZSTD_CONTEXT, part, part, list]
    }

    /// What `shares` come to once each is rounded up to whole units.
    pub(crate) fn total<const N: usize>(shares: [u64; N]) -> u64 {
        shares
            .iter()
            .fold(0_u64, |sum, share| sum.saturating_add(whole_units(*share)))
    }

    /// The largest share any upload path asks for at once for a blob of up to
    /// `10 000 x single_put_max` bytes: what `upload_buffer_bytes` must at least fund. Blobs
    /// above that have larger parts and are refused with the size to provide when their parts do
    /// not fit. A single request never exceeds a sampled upload, but a blob the small-blob cache
    /// admits holds its collection buffer too.
    pub(crate) fn largest(self, small_blob_max: u64) -> u64 {
        let small = small_blob_max.min(self.single_put_max);
        // The blob of the most parts whose plain parts are `single_put_max`: its compressed parts
        // are what zstd can make of `10 000 x single_put_max` bytes at worst, divided by 10 000.
        let capped = self.single_put_max.saturating_mul(MAX_MULTIPART_PARTS);
        let list = whole_units(Self::part_list(MAX_MULTIPART_PARTS));
        self.chunked(u64::MAX)
            .max(Self::total(
                self.sampled_shares_of(self.part_size(capped, true), list),
            ))
            .max(Self::total(Self::multipart_shares_of(
                self.part_size(capped, false),
                list,
            )))
            .max(self.single(small).saturating_add(small))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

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

    #[test]
    fn try_reserve_takes_only_what_is_free_and_never_waits() {
        let budget = budget(8);
        let held = budget.try_reserve(5 * MIB).expect("free");
        assert!(budget.try_reserve(4 * MIB).is_none(), "only 3 MiB are free");
        assert!(
            budget.try_reserve(9 * MIB).is_none(),
            "more than the budget"
        );
        let rest = budget.try_reserve(3 * MIB).expect("exactly what is free");
        assert_eq!(budget.available(), 0);
        drop((held, rest));
        assert_eq!(budget.available(), 8 * MIB);
    }

    /// The shares are rounded up to whole units once each, and are exactly the reservation: it
    /// cannot be one unit short, however unaligned the sizes.
    #[tokio::test]
    async fn shares_add_up_to_exactly_the_reservation() -> TestResult {
        let sizes = [5_242_881_u64, 4 * MIB, 5_250_430, 5_250_430, 100];
        let units: u64 = sizes.iter().map(|bytes| bytes.div_ceil(BUDGET_UNIT)).sum();
        // 19 471 units of bytes, 19 474 of shares: the case in which rounding each share
        // separately takes more than the sum of the bytes.
        assert!(units > sizes.iter().sum::<u64>().div_ceil(BUDGET_UNIT));
        let budget = UploadBudget::new(
            NonZeroBytes::new(gang_types::Bytes::new(units * BUDGET_UNIT)).ok_or("nonzero")?,
        );
        let shares = budget.reserve_shares(sizes).await?;
        assert_eq!(
            budget.available(),
            0,
            "the shares are the whole reservation"
        );
        let [first, ..] = shares;
        drop(first);
        assert_eq!(
            budget.available(),
            5_121 * BUDGET_UNIT,
            "each share is its own"
        );
        Ok(())
    }

    #[tokio::test]
    async fn shares_beyond_the_whole_budget_are_refused_whole() -> TestResult {
        let budget = budget(8);
        let error = budget
            .reserve_shares([4 * MIB, 4 * MIB, 1])
            .await
            .map(drop)
            .expect_err("a unit too many");
        assert!(matches!(error, PortError::Config(_)), "{error:?}");
        assert_eq!(budget.available(), 8 * MIB, "nothing was taken");
        Ok(())
    }

    /// The parts of every size are whole units, so that nothing is rounded between the amount
    /// validated against the budget and the shares taken from it.
    #[test]
    fn parts_are_whole_units_and_cover_what_zstd_can_make() {
        let sizes = UploadSizes {
            single_put_max: 5 * MIB + 1,
            concurrency: 4,
            compressed: true,
        };
        for size in [6 * MIB, 52_300_000_000, 60_000_000_000, 1 << 40] {
            for compressed in [false, true] {
                let part = sizes.part_size(size, compressed);
                assert_eq!(part % BUDGET_UNIT, 0, "{size} {compressed}");
                assert!(part > 5 * MIB, "at least `single_put_max`: {part}");
                let parts = sizes.parts(size, compressed);
                assert!(parts <= 10_000, "{parts}");
                assert_eq!(UploadSizes::part_list(parts), parts * COMPLETED_PART_BYTES);
            }
        }
        // 52 300 000 000 B compress to at most 52 504 296 875 B: 5 250 430 B a part, 5 128 units.
        assert_eq!(sizes.part_size(52_300_000_000, true), 5_251_072);
    }

    /// The case that failed on every retry: a blob of 52 300 000 000 B whose encoded parts are 5 250 430
    /// B, which is not a whole number of units, so that each share rounded up on its own and the
    /// shares came to more than the reservation made for them.
    #[tokio::test]
    async fn a_blob_whose_encoded_parts_are_unaligned_gets_all_its_shares() -> TestResult {
        let sizes = UploadSizes {
            single_put_max: 5 * MIB,
            concurrency: 10,
            compressed: true,
        };
        let shares = sizes.sampled_shares(52_300_000_000);
        let budget = UploadBudget::new(
            NonZeroBytes::new(gang_types::Bytes::new(UploadSizes::total(shares)))
                .ok_or("nonzero")?,
        );
        let held = budget.reserve_shares(shares).await?;
        assert_eq!(budget.available(), 0);
        drop(held);
        Ok(())
    }

    /// A blob of a bit more than `10 000 x single_put_max`: its parts are bigger than
    /// `single_put_max` (plain, and compressed from `9 961 x` on), and the minimum budget
    /// funds the largest blob whose parts are the minimum, as documented.
    #[test]
    fn the_minimum_budget_funds_blobs_up_to_the_part_count_cap() {
        for (single_put_max, concurrency) in [(5 * MIB, 10), (64 * MIB, 4), (5 * MIB + 1, 1)] {
            let sizes = UploadSizes {
                single_put_max,
                concurrency,
                compressed: true,
            };
            let capped = single_put_max * 10_000;
            let largest = sizes.largest(0);
            for size in [capped / 2, capped - 1, capped] {
                assert!(
                    largest >= UploadSizes::total(sizes.sampled_shares(size)),
                    "{size} at {single_put_max}"
                );
                assert!(largest >= UploadSizes::total(sizes.multipart_shares(size)));
            }
            // Past the cap parts grow, and the budget may not hold them: they are refused later.
            assert!(sizes.part_size(capped * 2, false) > sizes.part_size(capped, false));
        }
    }

    /// A blob whose plain parts are as many as S3 allows and whose compressed parts are fewer: the
    /// sampled upload, which cannot know which it will be, sizes its list for the larger count.
    #[test]
    fn the_list_of_a_sampled_upload_allows_for_plain_parts_too() {
        let sizes = UploadSizes {
            single_put_max: 5 * MIB,
            concurrency: 10,
            compressed: true,
        };
        let size = 52_439_040_000;
        assert_eq!(sizes.parts(size, false), 10_000);
        assert!(
            sizes.parts(size, true) < 10_000,
            "{}",
            sizes.parts(size, true)
        );
        assert_eq!(sizes.sampled_parts(size), 10_000);
        let [.., list] = sizes.sampled_shares(size);
        assert_eq!(list, 10_000 * COMPLETED_PART_BYTES);
    }

    /// What a completed part is charged is derived from the types, with the entity tag at the
    /// longest the controller takes.
    #[test]
    fn what_a_completed_part_is_charged_is_derived_from_its_parts() {
        let derived = size_of::<aws_sdk_s3::types::CompletedPart>()
            + MAX_ETAG_BYTES
            + ALLOCATION_OVERHEAD_BYTES;
        assert_eq!(
            COMPLETED_PART_BYTES,
            u64::try_from(derived).unwrap_or(u64::MAX)
        );
        // The entity tag of AWS, a quoted MD5 digest, is within it.
        const { assert!(34 <= MAX_ETAG_BYTES) };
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
        // entries of 40 B in the vector, 262 144 buckets of 41 B in the set and 73 B in the map,
        // and 116 508 x 36 + 20 B of encoded manifest.
        let manifest = 4_660_320 + 10_747_904 + 19_136_512 + 4_194_308;
        assert_eq!(
            sizes.chunked(u64::MAX),
            2 * 2 * MIB + 2 * 11 * 2 * MIB + manifest
        );
        // A 1 MiB blob holds its chunker, one chunk twice, and 9 entries in 16 buckets: 360 B,
        // 656 B, 1 168 B and 344 B.
        assert_eq!(
            sizes.chunked(MIB),
            2 * MIB + 2 * MIB + 360 + 656 + 1_168 + 344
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
            // A small blob is at most one request of `single_put_max`, held with its copy.
            for small in [1, 4096, 256 * 1024, single_put_max] {
                let small = small.min(single_put_max);
                let largest = sizes.largest(small);
                for path in [
                    sizes.single(single_put_max),
                    sizes.single(small).saturating_add(small),
                    sizes.chunked(u64::MAX),
                    UploadSizes::total(sizes.sampled_shares(single_put_max * 10_000)),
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
        use zstd::zstd_safe::{CCtx, CParameter};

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

        let mut compressor = gang_cas::ZstdCompressor::new(level)?;
        let mut rest: &[u8] = &input;
        while !rest.is_empty() {
            compressor.compress(&mut rest, &mut out[..64 * 1024])?;
        }
        assert!(
            (compressor.memory_bytes() as u64) <= STREAM_ZSTD_CONTEXT,
            "a streaming compressor holds {} B",
            compressor.memory_bytes()
        );
        Ok(())
    }
}
