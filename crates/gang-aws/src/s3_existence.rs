//! Bounded positive existence cache for S3 content-addressed blobs.
//!
//! Entries expire at `min(s3_expiry - min_remaining_lifetime, now + existence_ttl)` when S3
//! reports an `x-amz-expiration` deadline (or `now + existence_ttl` when no expiration header is
//! present) and are invalidated immediately when a read observes `NotFound` or an expiring object.

use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};
use std::time::Duration;

use gang_cas::SmallBlobCache;
use gang_clock::Timestamp;
use gang_types::Digest;
use lru::LruCache;
use opentelemetry::KeyValue;
use opentelemetry::metrics::Meter;
use parking_lot::Mutex;

use crate::config::S3Tuning;

const SNAPSHOT_MAGIC: &[u8; 5] = b"GESC\x03";
const SNAPSHOT_HEADER_BYTES: usize = 5 + 16 + 16 + 4;
const SNAPSHOT_ROW_BYTES: usize = 48;

/// Resident bytes of an existence cache of `capacity` entries once full, derived from `lru` 0.18:
/// each entry is one heap node of key, value and two list links, and the hash table, allocated
/// for `capacity` at construction, holds a key reference, a node pointer and a control byte per
/// bucket, with `hashbrown`'s buckets the next power of two of eight sevenths of the capacity
/// (at least four, and eight from four entries up).
#[must_use]
pub(crate) fn existence_cache_bytes(capacity: NonZeroUsize) -> u64 {
    let capacity = u64::try_from(capacity.get()).unwrap_or(u64::MAX);
    let node = size_of::<Digest>() + size_of::<Timestamp>() + 2 * size_of::<usize>();
    let bucket = 2 * size_of::<usize>() + 1;
    let buckets = match capacity {
        0..=3 => 4,
        4..=7 => 8,
        _ => (capacity.saturating_mul(8) / 7)
            .checked_next_power_of_two()
            .unwrap_or(u64::MAX),
    };
    capacity
        .saturating_mul(u64::try_from(node).unwrap_or(u64::MAX))
        .saturating_add(buckets.saturating_mul(u64::try_from(bucket).unwrap_or(u64::MAX)))
}

/// How many invalidation fences the cache keeps, a power of two. A digest shares its fence with
/// about one in this many others: a collision only costs the read or write that raced the other
/// digest's invalidation a cache fill, never a wrong answer.
const FENCES: usize = 4096;
const _: () = assert!(FENCES.is_power_of_two());

/// What a read or write of one digest saw of that digest's invalidations before it started. It may
/// keep what it learned (presence, bytes) only if [`S3ExistenceCache::unfenced`] still holds when
/// it ends: an invalidation of the same digest in between means the answer may be stale. An
/// invalidation of any other digest has nothing to do with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Fence(u64);

impl Fence {
    /// A fence that never holds: once its counter saturates, nothing is kept.
    const SATURATED: u64 = u64::MAX;
}

fn fence_index(digest: &Digest) -> usize {
    let hash = digest.hash();
    (usize::from(hash[0]) | usize::from(hash[1]) << 8) & (FENCES - 1)
}

/// Bounded LRU positive-existence cache keyed by content [`Digest`].
#[derive(Debug)]
pub(crate) struct S3ExistenceCache {
    min_remaining_lifetime: Duration,
    existence_ttl: Duration,
    state: Mutex<ExistenceState>,
}

#[derive(Debug)]
struct ExistenceState {
    entries: LruCache<Digest, Timestamp>,
    /// Invalidations per fence; see [`Fence`].
    fences: Box<[u64]>,
    /// Every fence bump, so that a snapshot is restored only into a cache nothing was invalidated in.
    invalidations: u64,
    revision: u64,
    saved: u64,
    small: Weak<SmallBlobCache>,
}

/// A small-blob cache that reports to `meter`: `gang.cache.small_blob.lookups` by `result` (`hit`,
/// `absent`, `expired`) and `gang.cache.small_blob.evictions` as counters, so each export interval
/// carries its own events, and `gang.cache.small_blob.resident_bytes` as a gauge.
fn metered_small_cache(capacity: u64, max_blob_bytes: u64, meter: &Meter) -> Arc<SmallBlobCache> {
    let lookups = meter
        .u64_counter("gang.cache.small_blob.lookups")
        .with_description("Small-blob cache lookups, by what they found.")
        .build();
    let evictions = meter
        .u64_counter("gang.cache.small_blob.evictions")
        .with_description("Small-blob cache entries removed to make room.")
        .build();
    let cache = Arc::new(
        SmallBlobCache::new(capacity, max_blob_bytes).observing(move |event| {
            match event.lookup() {
                Some(result) => lookups.add(1, &[KeyValue::new("result", result)]),
                None => evictions.add(1, &[]),
            }
        }),
    );
    let resident = Arc::downgrade(&cache);
    meter
        .u64_observable_gauge("gang.cache.small_blob.resident_bytes")
        .with_description("Bytes the small-blob cache charges against its capacity.")
        .with_unit("By")
        .with_callback(move |observer| {
            if let Some(cache) = resident.upgrade() {
                observer.observe(cache.resident_bytes(), &[]);
            }
        })
        .build();
    cache
}

impl ExistenceState {
    /// Whether nothing has invalidated `digest` since `fence` was taken.
    fn holds(&self, digest: &Digest, fence: Fence) -> bool {
        fence.0 != Fence::SATURATED && self.fences[fence_index(digest)] == fence.0
    }

    /// Records an invalidation of `digest`.
    fn fence(&mut self, digest: &Digest) {
        let fence = &mut self.fences[fence_index(digest)];
        *fence = fence.saturating_add(1);
        self.invalidations = self.invalidations.saturating_add(1);
    }
}

impl S3ExistenceCache {
    /// Builds a cache sized and TTL-bounded by `tuning`.
    pub(crate) fn new(tuning: &S3Tuning) -> Self {
        Self::with_bounds(
            tuning.existence_cache_entries,
            tuning.existence_ttl.get(),
            tuning.min_remaining_lifetime.get(),
        )
    }

    /// Builds a cache with explicit entry capacity, positive TTL, and minimum remaining S3 lifetime.
    pub(crate) fn with_bounds(
        capacity: NonZeroUsize,
        existence_ttl: Duration,
        min_remaining_lifetime: Duration,
    ) -> Self {
        Self {
            min_remaining_lifetime,
            existence_ttl,
            state: Mutex::new(ExistenceState {
                entries: LruCache::new(capacity),
                fences: vec![0; FENCES].into_boxed_slice(),
                invalidations: 0,
                revision: 0,
                saved: 0,
                small: Weak::new(),
            }),
        }
    }

    /// Returns whether `digest` has a fresh positive entry at `now`.
    ///
    /// Expired entries are evicted immediately on lookup.
    pub(crate) fn contains_fresh(&self, digest: &Digest, now: Timestamp) -> bool {
        let mut state = self.state.lock();
        let Some(&expires_at) = state.entries.get(digest) else {
            return false;
        };
        if now < expires_at {
            true
        } else {
            state.entries.pop(digest);
            state.revision = state.revision.wrapping_add(1);
            false
        }
    }

    /// Records a positive `HeadObject` or verified `GetObject` hit at `now` with optional S3
    /// `x-amz-expiration` timestamp.
    ///
    /// If the computed deadline is already at or before `now`, any existing entry is removed from
    /// both the existence cache and the small-blob cache.
    pub(crate) fn record_head(
        &self,
        digest: Digest,
        s3_expiry: Option<Timestamp>,
        now: Timestamp,
        fence: Fence,
    ) {
        self.record(digest, s3_expiry, now, fence, None, false);
    }

    fn record(
        &self,
        digest: Digest,
        s3_expiry: Option<Timestamp>,
        now: Timestamp,
        fence: Fence,
        bytes: Option<&[u8]>,
        is_write: bool,
    ) {
        let expires_at = self.compute_expiry(s3_expiry, now);
        let ttl_deadline = now + self.existence_ttl;
        let mut state = self.state.lock();
        let previous = state.entries.peek(&digest).copied();
        if state.holds(&digest, fence) {
            let shortened = previous.is_some_and(|prev| expires_at < prev)
                || now >= expires_at
                || (is_write && expires_at < ttl_deadline);
            if shortened {
                state.fence(&digest);
            }
            Self::insert_or_evict(&mut state, digest, expires_at, now);
            if let Some(cache) = state.small.upgrade() {
                if now < expires_at {
                    if let Some(bytes) = bytes {
                        cache.insert(digest, bytes, expires_at, now);
                    } else {
                        cache.clamp_expiry(&digest, expires_at, now);
                    }
                } else {
                    cache.invalidate(&digest);
                }
            }
        } else if now >= expires_at || previous.is_some_and(|prev| expires_at < prev) {
            state.fence(&digest);
            if previous.is_some() {
                Self::insert_or_evict(&mut state, digest, expires_at, now);
            }
            if let Some(cache) = state.small.upgrade() {
                if now < expires_at {
                    cache.clamp_expiry(&digest, expires_at, now);
                } else {
                    cache.invalidate(&digest);
                }
            }
        }
    }

    /// The fence a read or write of `digest` takes before it starts.
    pub(crate) fn fence(&self, digest: &Digest) -> Fence {
        Fence(self.state.lock().fences[fence_index(digest)])
    }

    /// Admits a verified upload's presence and optional bytes under the same invalidation fence.
    pub(crate) fn record_write(
        &self,
        digest: Digest,
        s3_expiry: Option<Timestamp>,
        now: Timestamp,
        fence: Fence,
        bytes: Option<&[u8]>,
    ) {
        self.record(digest, s3_expiry, now, fence, bytes, true);
    }

    /// Removes `digest` immediately (for example on `NotFound`, expiry, or corruption).
    pub(crate) fn invalidate(&self, digest: &Digest) {
        self.invalidate_many(std::slice::from_ref(digest));
    }

    pub(crate) fn invalidate_many(&self, digests: &[Digest]) {
        if digests.is_empty() {
            return;
        }
        let mut state = self.state.lock();
        let small = state.small.upgrade();
        for digest in digests {
            state.fence(digest);
            if state.entries.pop(digest).is_some() {
                state.revision = state.revision.wrapping_add(1);
            }
            if let Some(cache) = &small {
                cache.invalidate(digest);
            }
        }
    }

    pub(crate) fn small_cache(&self, capacity: u64, max_blob_bytes: u64) -> Arc<SmallBlobCache> {
        let mut state = self.state.lock();
        let cache = state.small.upgrade().unwrap_or_else(|| {
            metered_small_cache(
                capacity,
                max_blob_bytes,
                &opentelemetry::global::meter("gang.cache"),
            )
        });
        state.small = Arc::downgrade(&cache);
        cache
    }

    fn insert_or_evict(
        state: &mut ExistenceState,
        digest: Digest,
        expires_at: Timestamp,
        now: Timestamp,
    ) {
        state.revision = state.revision.wrapping_add(1);
        if now < expires_at {
            state.entries.put(digest, expires_at);
        } else {
            state.entries.pop(&digest);
        }
    }

    /// Runs `f`, under the cache's lock, if `digest` has not been invalidated since `fence`.
    pub(crate) fn if_unfenced(&self, digest: &Digest, fence: Fence, f: impl FnOnce()) {
        let state = self.state.lock();
        if state.holds(digest, fence) {
            f();
        }
    }

    pub(crate) fn restore_epoch(&self) -> (u64, u64) {
        let state = self.state.lock();
        (state.invalidations, state.revision)
    }

    /// Returns a compressed snapshot and its revision when state changed.
    pub(crate) fn snapshot(&self, now: Timestamp) -> std::io::Result<Option<(Vec<u8>, u64)>> {
        let state = self.state.lock();
        if state.revision == state.saved {
            return Ok(None);
        }
        let mut raw = Vec::new();
        raw.extend_from_slice(SNAPSHOT_MAGIC);
        raw.extend_from_slice(&self.existence_ttl.as_millis().to_le_bytes());
        raw.extend_from_slice(&self.min_remaining_lifetime.as_millis().to_le_bytes());
        let count = state
            .entries
            .iter()
            .filter(|(_, expiry)| **expiry > now)
            .count();
        let count = u32::try_from(count).map_err(|_| std::io::Error::other("too many entries"))?;
        raw.extend_from_slice(&count.to_le_bytes());
        for (digest, expiry) in state.entries.iter().filter(|(_, expiry)| **expiry > now) {
            raw.extend_from_slice(digest.hash());
            raw.extend_from_slice(&digest.size().to_le_bytes());
            raw.extend_from_slice(&(expiry.as_unix_millis() / 1000).to_le_bytes());
        }
        let revision = state.revision;
        drop(state);
        Ok(Some((
            zstd::stream::encode_all(raw.as_slice(), 1)?,
            revision,
        )))
    }

    pub(crate) fn saved(&self, revision: u64) {
        let mut state = self.state.lock();
        if state.revision == revision {
            state.saved = revision;
        }
    }

    /// Validates the entire snapshot before importing any entries.
    pub(crate) fn restore(
        &self,
        data: &[u8],
        now: Timestamp,
        epoch: (u64, u64),
    ) -> std::io::Result<()> {
        use std::io::Read as _;

        let capacity = self.state.lock().entries.cap().get();
        let max = capacity
            .checked_mul(SNAPSHOT_ROW_BYTES)
            .and_then(|n| n.checked_add(SNAPSHOT_HEADER_BYTES))
            .ok_or_else(|| std::io::Error::other("snapshot limit overflow"))?;
        let mut raw = Vec::new();
        let mut decoder = zstd::stream::read::Decoder::new(data)?;
        decoder.window_log_max(22)?;
        decoder
            .take(u64::try_from(max).unwrap_or(u64::MAX).saturating_add(1))
            .read_to_end(&mut raw)?;
        if raw.len() < SNAPSHOT_HEADER_BYTES || raw.get(..5) != Some(SNAPSHOT_MAGIC.as_slice()) {
            return Err(std::io::Error::other("invalid snapshot header"));
        }
        let ttl = u128::from_le_bytes(
            raw[5..21]
                .try_into()
                .map_err(|_| std::io::Error::other("invalid ttl"))?,
        );
        let min_remaining = u128::from_le_bytes(
            raw[21..37]
                .try_into()
                .map_err(|_| std::io::Error::other("invalid min_remaining_lifetime"))?,
        );
        if ttl != self.existence_ttl.as_millis()
            || min_remaining != self.min_remaining_lifetime.as_millis()
        {
            return Err(std::io::Error::other("snapshot expiry policy differs"));
        }
        let count = u32::from_le_bytes(
            raw[37..SNAPSHOT_HEADER_BYTES]
                .try_into()
                .map_err(|_| std::io::Error::other("invalid count"))?,
        ) as usize;
        if count > capacity
            || count
                .checked_mul(SNAPSHOT_ROW_BYTES)
                .and_then(|n| n.checked_add(SNAPSHOT_HEADER_BYTES))
                != Some(raw.len())
        {
            return Err(std::io::Error::other("invalid snapshot size"));
        }
        let mut entries = Vec::with_capacity(count);
        for row in raw[SNAPSHOT_HEADER_BYTES..].chunks_exact(SNAPSHOT_ROW_BYTES) {
            let hash = row[..32]
                .try_into()
                .map_err(|_| std::io::Error::other("invalid hash"))?;
            let size = u64::from_le_bytes(
                row[32..40]
                    .try_into()
                    .map_err(|_| std::io::Error::other("invalid size"))?,
            );
            let secs = u64::from_le_bytes(
                row[40..48]
                    .try_into()
                    .map_err(|_| std::io::Error::other("invalid expiry"))?,
            );
            let millis = secs
                .checked_mul(1000)
                .ok_or_else(|| std::io::Error::other("invalid expiry"))?;
            let expiry = Timestamp::from_unix_millis(millis);
            if expiry > now + self.existence_ttl {
                return Err(std::io::Error::other("expiry exceeds policy"));
            }
            if expiry > now {
                entries.push((Digest::new(hash, size), expiry));
            }
        }
        let mut state = self.state.lock();
        if (state.invalidations, state.revision) != epoch {
            return Ok(());
        }
        // LRU iteration exports newest first; restore in reverse.
        for (digest, expiry) in entries.into_iter().rev() {
            state.entries.put(digest, expiry);
        }
        Ok(())
    }

    pub(crate) fn compute_expiry(&self, s3_expiry: Option<Timestamp>, now: Timestamp) -> Timestamp {
        let ttl_deadline = now + self.existence_ttl;
        match s3_expiry {
            Some(expiry) => ttl_deadline.min(expiry - self.min_remaining_lifetime),
            None => ttl_deadline,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    /// Worked by hand for the default of 1 048 576 entries: 64 B per node, and a table of
    /// `next_pow2(1 048 576 x 8 / 7)` = 2 097 152 buckets of 17 B.
    #[test]
    fn a_full_existence_cache_holds_its_nodes_and_its_table() {
        let bytes =
            |capacity: usize| existence_cache_bytes(NonZeroUsize::new(capacity).expect("nonzero"));
        assert_eq!(bytes(1_048_576), 1_048_576 * 64 + 2_097_152 * 17);
        assert_eq!(bytes(1_048_576), 102_760_448);
        assert_eq!(
            bytes(1),
            64 + 4 * 17,
            "a single entry still gets a 4-bucket table"
        );
        assert_eq!(bytes(4), 4 * 64 + 8 * 17);
        assert_eq!(bytes(8), 8 * 64 + 16 * 17);
        assert_eq!(bytes(15), 15 * 64 + 32 * 17);
    }

    #[test]
    fn snapshot_round_trip_filters_expired_and_skips_clean() -> TestResult {
        let cap = NonZeroUsize::MIN.saturating_add(2);
        let margin = Duration::from_hours(12);
        let cache = S3ExistenceCache::with_bounds(cap, Duration::from_secs(10), margin);
        let now = Timestamp::from_unix_millis(1_000_000);
        let stale = Digest::from_bytes(b"stale");
        let fresh = Digest::from_bytes(b"fresh");
        cache.record_write(stale, None, now, cache.fence(&stale), None);
        cache.record_write(
            fresh,
            None,
            now + Duration::from_secs(5),
            cache.fence(&fresh),
            None,
        );
        let (snapshot, revision) = cache
            .snapshot(now + Duration::from_secs(10))?
            .ok_or("missing snapshot")?;
        cache.saved(revision);
        assert!(cache.snapshot(now)?.is_none());
        let restored = S3ExistenceCache::with_bounds(cap, Duration::from_secs(10), margin);
        restored.restore(
            &snapshot,
            now + Duration::from_secs(10),
            restored.restore_epoch(),
        )?;
        assert!(!restored.contains_fresh(&stale, now + Duration::from_secs(10)));
        assert!(restored.contains_fresh(&fresh, now + Duration::from_secs(10)));
        assert!(
            restored
                .restore(b"garbage", now, restored.restore_epoch())
                .is_err()
        );
        let old_version = zstd::stream::encode_all(&b"GESC\x02\0\0\0\0"[..], 1)?;
        assert!(
            restored
                .restore(&old_version, now, restored.restore_epoch())
                .is_err()
        );
        let future_version = zstd::stream::encode_all(&b"GESC\x04\0\0\0\0"[..], 1)?;
        assert!(
            restored
                .restore(&future_version, now, restored.restore_epoch())
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn corrupt_or_oversized_snapshot_never_partially_imports() -> TestResult {
        let cache = S3ExistenceCache::with_bounds(
            NonZeroUsize::MIN,
            Duration::from_hours(1),
            Duration::from_hours(12),
        );
        let now = Timestamp::from_unix_millis(1_000_000);
        let mut raw = Vec::from(&b"GESC\x03"[..]);
        raw.extend_from_slice(&Duration::from_hours(1).as_millis().to_le_bytes());
        raw.extend_from_slice(&Duration::from_hours(12).as_millis().to_le_bytes());
        raw.extend_from_slice(&2_u32.to_le_bytes());
        raw.extend_from_slice(&[0; 96]);
        let oversized = zstd::stream::encode_all(raw.as_slice(), 1)?;
        assert!(
            cache
                .restore(&oversized, now, cache.restore_epoch())
                .is_err()
        );
        let mut truncated = Vec::from(&b"GESC\x03"[..]);
        truncated.extend_from_slice(&Duration::from_hours(1).as_millis().to_le_bytes());
        truncated.extend_from_slice(&Duration::from_hours(12).as_millis().to_le_bytes());
        truncated.extend_from_slice(&1_u32.to_le_bytes());
        truncated.extend_from_slice(&[0; 47]);
        let truncated = zstd::stream::encode_all(truncated.as_slice(), 1)?;
        assert!(
            cache
                .restore(&truncated, now, cache.restore_epoch())
                .is_err()
        );
        assert!(!cache.contains_fresh(&Digest::new([0; 32], 0), now));
        Ok(())
    }

    #[test]
    fn restore_does_not_resurrect_entries_after_invalidation() -> TestResult {
        let cache = S3ExistenceCache::with_bounds(
            NonZeroUsize::MIN,
            Duration::from_hours(1),
            Duration::from_hours(12),
        );
        let now = Timestamp::from_unix_millis(1_000_000);
        let digest = Digest::from_bytes(b"stale");
        cache.record_write(digest, None, now, cache.fence(&digest), None);
        let (snapshot, _) = cache.snapshot(now)?.ok_or("missing snapshot")?;
        let restored = S3ExistenceCache::with_bounds(
            NonZeroUsize::MIN,
            Duration::from_hours(1),
            Duration::from_hours(12),
        );
        let epoch = restored.restore_epoch();
        restored.invalidate(&digest);
        restored.restore(&snapshot, now, epoch)?;
        assert!(!restored.contains_fresh(&digest, now));
        Ok(())
    }

    #[test]
    fn snapshot_rejects_tightened_policy_and_impossible_expiry() -> TestResult {
        let now = Timestamp::from_unix_millis(1_000_000);
        let original = S3ExistenceCache::with_bounds(
            NonZeroUsize::MIN,
            Duration::from_hours(1),
            Duration::from_hours(12),
        );
        let digest = Digest::from_bytes(b"old policy");
        original.record_write(digest, None, now, original.fence(&digest), None);
        let (snapshot, _) = original.snapshot(now)?.ok_or("missing snapshot")?;
        let tightened = S3ExistenceCache::with_bounds(
            NonZeroUsize::MIN,
            Duration::from_secs(10),
            Duration::from_hours(12),
        );
        assert!(
            tightened
                .restore(&snapshot, now, tightened.restore_epoch())
                .is_err()
        );
        assert!(!tightened.contains_fresh(&digest, now));
        let stricter_margin = S3ExistenceCache::with_bounds(
            NonZeroUsize::MIN,
            Duration::from_hours(1),
            Duration::from_hours(24),
        );
        assert!(
            stricter_margin
                .restore(&snapshot, now, stricter_margin.restore_epoch())
                .is_err()
        );
        let mut raw = zstd::stream::decode_all(snapshot.as_slice())?;
        let expiry = raw
            .get_mut(SNAPSHOT_HEADER_BYTES + 40..SNAPSHOT_HEADER_BYTES + 48)
            .ok_or("missing expiry")?;
        expiry.copy_from_slice(&u64::MAX.to_le_bytes());
        let invalid = zstd::stream::encode_all(raw.as_slice(), 1)?;
        let target = S3ExistenceCache::with_bounds(
            NonZeroUsize::MIN,
            Duration::from_hours(1),
            Duration::from_hours(12),
        );
        assert!(
            target
                .restore(&invalid, now, target.restore_epoch())
                .is_err()
        );
        assert!(!target.contains_fresh(&digest, now));
        Ok(())
    }

    #[test]
    fn ttl_expires_entries_when_s3_expiry_is_absent() {
        let cap = NonZeroUsize::MIN.saturating_add(15);
        let cache =
            S3ExistenceCache::with_bounds(cap, Duration::from_mins(5), Duration::from_hours(12));
        let digest = Digest::from_bytes(b"ttl-only");
        let t0 = Timestamp::from_unix_millis(1_000_000);

        cache.record_write(digest, None, t0, cache.fence(&digest), None);
        assert!(cache.contains_fresh(&digest, t0));
        assert!(cache.contains_fresh(
            &digest,
            t0 + Duration::from_mins(5) - Duration::from_millis(1)
        ));
        assert!(!cache.contains_fresh(&digest, t0 + Duration::from_mins(5)));
    }

    #[test]
    fn expiry_is_clamped_to_s3_expiry_minus_margin() {
        let cap = NonZeroUsize::MIN.saturating_add(15);
        let cache =
            S3ExistenceCache::with_bounds(cap, Duration::from_hours(1), Duration::from_mins(10));
        let digest = Digest::from_bytes(b"clamped");
        let now = Timestamp::from_unix_millis(1_000_000);
        // S3 expiry is 700s away, margin is 600s -> usable for 100s (< 1h TTL).
        let s3_expiry = now + Duration::from_secs(700);

        cache.record_head(digest, Some(s3_expiry), now, cache.fence(&digest));
        assert!(cache.contains_fresh(&digest, now + Duration::from_secs(99)));
        assert!(!cache.contains_fresh(&digest, now + Duration::from_secs(100)));
    }

    #[test]
    fn expiry_is_clamped_to_now_plus_ttl_when_s3_lifetime_is_longer() {
        let cap = NonZeroUsize::MIN.saturating_add(15);
        let cache =
            S3ExistenceCache::with_bounds(cap, Duration::from_mins(1), Duration::from_mins(10));
        let digest = Digest::from_bytes(b"ttl-shorter");
        let now = Timestamp::from_unix_millis(1_000_000);
        let s3_expiry = now + Duration::from_hours(2);

        cache.record_head(digest, Some(s3_expiry), now, cache.fence(&digest));
        assert!(cache.contains_fresh(&digest, now + Duration::from_secs(59)));
        assert!(!cache.contains_fresh(&digest, now + Duration::from_mins(1)));
    }

    #[test]
    fn already_expiring_head_is_not_cached_and_evicts_both_caches() {
        let cap = NonZeroUsize::MIN.saturating_add(15);
        let cache =
            S3ExistenceCache::with_bounds(cap, Duration::from_hours(1), Duration::from_mins(1));
        let small = cache.small_cache(1024, 1024);
        let bytes = b"already-expiring";
        let digest = Digest::from_bytes(bytes);
        let t0 = Timestamp::from_unix_millis(1_000_000);

        cache.record_write(
            digest,
            Some(t0 + Duration::from_mins(2)),
            t0,
            cache.fence(&digest),
            Some(bytes),
        );
        assert!(cache.contains_fresh(&digest, t0));
        assert!(small.get(&digest, t0).is_some());

        // Recording a head whose S3 expiry is within the 60s margin evicts both caches.
        cache.record_head(
            digest,
            Some(t0 + Duration::from_mins(1)),
            t0,
            cache.fence(&digest),
        );
        assert!(!cache.contains_fresh(&digest, t0));
        assert!(small.get(&digest, t0).is_none());
    }

    #[test]
    fn shorter_positive_head_clamps_resident_small_blob_deadline() {
        let cap = NonZeroUsize::MIN.saturating_add(15);
        let cache =
            S3ExistenceCache::with_bounds(cap, Duration::from_hours(1), Duration::from_mins(1));
        let small = cache.small_cache(1024, 1024);
        let bytes = b"tightened-lifecycle";
        let digest = Digest::from_bytes(bytes);
        let t0 = Timestamp::from_unix_millis(1_000_000);

        cache.record_write(
            digest,
            Some(t0 + Duration::from_hours(2)),
            t0,
            cache.fence(&digest),
            Some(bytes),
        );
        assert!(cache.contains_fresh(&digest, t0 + Duration::from_mins(30)));
        assert!(small.get(&digest, t0 + Duration::from_mins(30)).is_some());

        // Bucket lifecycle shortened: head now reports 70s remaining (10s usable).
        cache.record_head(
            digest,
            Some(t0 + Duration::from_secs(70)),
            t0,
            cache.fence(&digest),
        );
        assert!(cache.contains_fresh(&digest, t0 + Duration::from_secs(9)));
        assert!(small.get(&digest, t0 + Duration::from_secs(9)).is_some());
        assert!(!cache.contains_fresh(&digest, t0 + Duration::from_secs(10)));
        assert!(small.get(&digest, t0 + Duration::from_secs(10)).is_none());
    }

    #[test]
    fn concurrent_shorter_write_clamps_both_caches_despite_stale_fence() {
        let cap = NonZeroUsize::MIN.saturating_add(15);
        let cache =
            S3ExistenceCache::with_bounds(cap, Duration::from_hours(1), Duration::from_mins(1));
        let small = cache.small_cache(1024, 1024);
        let bytes = b"concurrent-write";
        let digest = Digest::from_bytes(bytes);
        let t0 = Timestamp::from_unix_millis(1_000_000);

        // Both concurrent writes capture fence `g`.
        let g = cache.fence(&digest);
        // First write finishes with 120s expiry (60s usable) and fences the blob.
        cache.record_write(
            digest,
            Some(t0 + Duration::from_mins(2)),
            t0,
            g,
            Some(bytes),
        );
        assert_ne!(
            cache.fence(&digest),
            g,
            "the shortened write fenced the blob"
        );

        // Second write finishes with 70s expiry (10s usable) carrying the stale fence `g`:
        // it must still tighten both caches from 60s down to 10s.
        cache.record_write(
            digest,
            Some(t0 + Duration::from_secs(70)),
            t0,
            g,
            Some(bytes),
        );
        assert!(cache.contains_fresh(&digest, t0 + Duration::from_secs(9)));
        assert!(small.get(&digest, t0 + Duration::from_secs(9)).is_some());
        assert!(!cache.contains_fresh(&digest, t0 + Duration::from_secs(10)));
        assert!(small.get(&digest, t0 + Duration::from_secs(10)).is_none());

        // A stale fence must never resurrect an absent entry.
        let absent = Digest::from_bytes(b"never-admitted");
        let stale = cache.fence(&absent);
        cache.invalidate(&absent);
        cache.record_write(absent, Some(t0 + Duration::from_secs(70)), t0, stale, None);
        assert!(!cache.contains_fresh(&absent, t0));
    }

    /// Two digests may share a fence. That only ever costs the racing write its cache fill; the
    /// other way round, a write whose own digest was invalidated being kept, is what the fence is for.
    #[test]
    fn a_blob_sharing_a_fence_slot_with_an_invalidated_one_is_not_kept_the_safe_way_round() {
        let cache = S3ExistenceCache::with_bounds(
            NonZeroUsize::MIN.saturating_add(15),
            Duration::from_hours(1),
            Duration::from_mins(1),
        );
        let now = Timestamp::from_unix_millis(1_000_000);
        let digest = Digest::from_bytes(b"the blob in flight");
        let unrelated = Digest::from_bytes(b"a blob nobody asked about");
        let sharing = (0_u32..1_000_000)
            .map(|index| Digest::from_bytes(&index.to_le_bytes()))
            .find(|other| fence_index(other) == fence_index(&digest))
            .expect("one in 4096 shares the slot: a million candidates have one");
        assert_ne!(fence_index(&unrelated), fence_index(&digest));

        let fence = cache.fence(&digest);
        cache.invalidate(&unrelated);
        cache.record_write(digest, None, now, fence, None);
        assert!(
            cache.contains_fresh(&digest, now),
            "an unrelated invalidation fences nothing"
        );

        let other = Digest::from_bytes(b"in flight beside it");
        let fence = cache.fence(&other);
        cache.invalidate(&other);
        cache.record_write(other, None, now, fence, None);
        assert!(
            !cache.contains_fresh(&other, now),
            "an invalidation of the blob itself still fences it"
        );

        let fence = cache.fence(&digest);
        cache.invalidate(&sharing);
        cache.invalidate(&digest);
        cache.record_write(digest, None, now, fence, None);
        assert!(!cache.contains_fresh(&digest, now));
    }

    #[test]
    fn invalidate_removes_entry_and_capacity_evicts_lru() {
        let cap = NonZeroUsize::MIN.saturating_add(1); // capacity = 2
        let cache =
            S3ExistenceCache::with_bounds(cap, Duration::from_hours(1), Duration::from_hours(12));
        let d1 = Digest::from_bytes(b"d1");
        let d2 = Digest::from_bytes(b"d2");
        let d3 = Digest::from_bytes(b"d3");
        let now = Timestamp::from_unix_millis(1_000_000);

        cache.record_write(d1, None, now, cache.fence(&d1), None);
        cache.record_write(d2, None, now, cache.fence(&d2), None);
        // Touch d1 so d2 becomes LRU.
        assert!(cache.contains_fresh(&d1, now));
        cache.record_write(d3, None, now, cache.fence(&d3), None);
        assert!(cache.contains_fresh(&d1, now));
        assert!(!cache.contains_fresh(&d2, now));
        assert!(cache.contains_fresh(&d3, now));

        cache.invalidate(&d1);
        assert!(!cache.contains_fresh(&d1, now));
    }

    #[test]
    fn invalidate_many_fences_once_and_removes_both_caches() {
        let cache = S3ExistenceCache::with_bounds(
            NonZeroUsize::MIN.saturating_add(2),
            Duration::from_hours(1),
            Duration::from_hours(12),
        );
        let small = cache.small_cache(1024, 1024);
        let now = Timestamp::from_unix_millis(1_000_000);
        let first = Digest::from_bytes(b"first");
        let second = Digest::from_bytes(b"second");
        let retained = Digest::from_bytes(b"retained");
        for (digest, bytes) in [
            (first, &b"first"[..]),
            (second, &b"second"[..]),
            (retained, &b"retained"[..]),
        ] {
            cache.record_write(digest, None, now, cache.fence(&digest), Some(bytes));
        }
        let before = [first, second, retained].map(|digest| cache.fence(&digest));
        cache.invalidate_many(&[]);
        assert_eq!(
            [first, second, retained].map(|digest| cache.fence(&digest)),
            before,
            "nothing invalidated, nothing fenced"
        );
        cache.invalidate_many(&[first, second]);
        assert_ne!(cache.fence(&first), before[0]);
        assert_ne!(cache.fence(&second), before[1]);
        assert_eq!(
            cache.fence(&retained),
            before[2],
            "a blob that was not invalidated keeps its fence"
        );
        for digest in [first, second] {
            assert!(!cache.contains_fresh(&digest, now));
            assert!(small.get(&digest, now).is_none());
        }
        assert!(cache.contains_fresh(&retained, now));
        assert!(small.get(&retained, now).is_some());
    }

    /// What the exporter that feeds `CloudWatch` writes, one EMF record per line.
    #[derive(Clone, Default)]
    struct EmfLines(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for EmfLines {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().write(bytes)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl EmfLines {
        /// The records exported since the last call.
        fn records(&self) -> Vec<serde_json::Value> {
            let bytes = std::mem::take(&mut *self.0.lock());
            std::str::from_utf8(&bytes)
                .expect("UTF-8 EMF records")
                .lines()
                .map(|line| serde_json::from_str(line).expect("EMF JSON"))
                .collect()
        }
    }

    /// The series of `metric` in `records`, sorted: `(result, aggregation, value)`.
    fn series(records: &[serde_json::Value], metric: &str) -> Vec<(String, String, u64)> {
        let mut series: Vec<_> = records
            .iter()
            .filter_map(|record| {
                Some((
                    record["result"].as_str().unwrap_or_default().to_owned(),
                    record["aggregation"].as_str()?.to_owned(),
                    record[metric].as_u64()?,
                ))
            })
            .collect();
        series.sort();
        series
    }

    fn point(result: &str, aggregation: &str, value: u64) -> (String, String, u64) {
        (result.to_owned(), aggregation.to_owned(), value)
    }

    /// `CloudWatch` sums counters, so each interval must carry its own events; the size is a gauge.
    #[test]
    fn small_cache_events_export_as_counters_and_its_size_as_a_gauge() {
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};

        let lines = EmfLines::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(
                PeriodicReader::builder(crate::EmfExporter::new("gang.test", lines.clone()))
                    .with_interval(Duration::from_hours(1))
                    .build(),
            )
            .build();
        let cache = metered_small_cache(2_000, 100, &provider.meter("gang.cache"));
        let now = Timestamp::from_unix_millis(1);
        let expiry = Timestamp::from_unix_millis(2);
        let blobs: Vec<_> = (0_u8..3)
            .map(|index| {
                let bytes = [index; 100];
                (Digest::from_bytes(&bytes), bytes)
            })
            .collect();
        // The cache has room for two of them: the third pushes the least recently used out.
        for (digest, bytes) in &blobs {
            cache.insert(*digest, bytes, expiry, now);
        }
        assert!(cache.get(&blobs[0].0, now).is_none(), "evicted: absent");
        assert!(cache.get(&blobs[1].0, now).is_some());
        assert!(cache.get(&blobs[2].0, now).is_some());
        assert!(cache.get(&blobs[2].0, expiry).is_none(), "expired");

        provider.force_flush().expect("exported");
        let records = lines.records();
        assert_eq!(
            series(&records, "gang.cache.small_blob.lookups"),
            [
                point("absent", "counter", 1),
                point("expired", "counter", 1),
                point("hit", "counter", 2),
            ]
        );
        assert_eq!(
            series(&records, "gang.cache.small_blob.evictions"),
            [point("", "counter", 1)]
        );
        assert_eq!(
            series(&records, "gang.cache.small_blob.resident_bytes"),
            [point("", "gauge", cache.resident_bytes())]
        );

        assert!(cache.get(&blobs[1].0, now).is_some());
        provider.force_flush().expect("exported");
        assert_eq!(
            series(&lines.records(), "gang.cache.small_blob.lookups"),
            [point("hit", "counter", 1)],
            "the second interval carries only its own lookup"
        );
    }
}
