//! Bounded positive existence cache for S3 content-addressed blobs.
//!
//! Entries expire at `min(last_modified + consider_expired_after, now + existence_ttl)` (or
//! `now + existence_ttl` when `consider_expired_after` is unset) and are invalidated immediately
//! when a read observes `NotFound` or an expired object.

use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};
use std::time::Duration;

use gang_cas::SmallBlobCache;
use gang_clock::Timestamp;
use gang_types::Digest;
use lru::LruCache;
use parking_lot::Mutex;

use crate::config::{ExpiryAge, S3Tuning};

/// Bounded LRU positive-existence cache keyed by content [`Digest`].
#[derive(Debug)]
pub(crate) struct S3ExistenceCache {
    consider_expired_after: Option<Duration>,
    existence_ttl: Duration,
    state: Mutex<ExistenceState>,
}

#[derive(Debug)]
struct ExistenceState {
    entries: LruCache<Digest, Timestamp>,
    generation: u64,
    revision: u64,
    saved: u64,
    small: Weak<SmallBlobCache>,
}

impl S3ExistenceCache {
    /// Builds a cache sized and TTL-bounded by `tuning`.
    pub(crate) fn new(tuning: &S3Tuning) -> Self {
        Self::with_bounds(
            tuning.existence_cache_entries,
            tuning.existence_ttl.get(),
            tuning.consider_expired_after,
        )
    }

    /// Builds a cache with explicit entry capacity, positive TTL, and optional object expiry age.
    pub(crate) fn with_bounds(
        capacity: NonZeroUsize,
        existence_ttl: Duration,
        consider_expired_after: Option<ExpiryAge>,
    ) -> Self {
        Self {
            consider_expired_after: consider_expired_after
                .map(|age| Duration::from_secs(u64::from(age.as_secs()))),
            existence_ttl,
            state: Mutex::new(ExistenceState {
                entries: LruCache::new(capacity),
                generation: 0,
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

    /// Records a positive `HeadObject` hit at `now` with optional S3 `last_modified` timestamp.
    ///
    /// If the computed expiry is already at or before `now`, any existing entry is removed.
    pub(crate) fn record_head(
        &self,
        digest: Digest,
        last_modified: Option<Timestamp>,
        now: Timestamp,
        generation: u64,
    ) {
        self.record(digest, last_modified, now, generation, None);
    }

    fn record(
        &self,
        digest: Digest,
        last_modified: Option<Timestamp>,
        now: Timestamp,
        generation: u64,
        bytes: Option<&[u8]>,
    ) {
        let expires_at = self.compute_expiry(last_modified, now);
        let mut state = self.state.lock();
        if state.generation == generation && generation != u64::MAX {
            Self::insert_or_evict(&mut state, digest, expires_at, now);
            if let Some(bytes) = bytes
                && let Some(cache) = state.small.upgrade()
            {
                cache.insert(digest, bytes, expires_at, now);
            }
        }
    }

    pub(crate) fn generation(&self) -> u64 {
        self.state.lock().generation
    }

    /// Admits a verified upload's presence and optional bytes under the same invalidation fence.
    pub(crate) fn record_write(
        &self,
        digest: Digest,
        started: Timestamp,
        now: Timestamp,
        generation: u64,
        bytes: Option<&[u8]>,
    ) {
        // HTTP Last-Modified truncates to seconds; upload completion can only be later.
        let modified = Timestamp::from_unix_millis(started.as_unix_millis() / 1000 * 1000);
        self.record(digest, Some(modified), now, generation, bytes);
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
        state.generation = state.generation.saturating_add(1);
        let small = state.small.upgrade();
        for digest in digests {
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
        let cache = state
            .small
            .upgrade()
            .unwrap_or_else(|| Arc::new(SmallBlobCache::new(capacity, max_blob_bytes)));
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

    pub(crate) fn if_generation(&self, generation: u64, f: impl FnOnce()) {
        let state = self.state.lock();
        if state.generation == generation && generation != u64::MAX {
            f();
        }
    }

    pub(crate) fn restore_epoch(&self) -> (u64, u64) {
        let state = self.state.lock();
        (state.generation, state.revision)
    }

    /// Returns a compressed snapshot and its revision when state changed.
    pub(crate) fn snapshot(&self, now: Timestamp) -> std::io::Result<Option<(Vec<u8>, u64)>> {
        let state = self.state.lock();
        if state.revision == state.saved {
            return Ok(None);
        }
        let mut raw = Vec::new();
        raw.extend_from_slice(b"GESC\x02");
        raw.extend_from_slice(&self.existence_ttl.as_millis().to_le_bytes());
        raw.extend_from_slice(
            &self
                .consider_expired_after
                .map_or(u64::MAX, |age| age.as_secs())
                .to_le_bytes(),
        );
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
            .checked_mul(48)
            .and_then(|n| n.checked_add(33))
            .ok_or_else(|| std::io::Error::other("snapshot limit overflow"))?;
        let mut raw = Vec::new();
        let mut decoder = zstd::stream::read::Decoder::new(data)?;
        decoder.window_log_max(22)?;
        decoder
            .take(u64::try_from(max).unwrap_or(u64::MAX).saturating_add(1))
            .read_to_end(&mut raw)?;
        if raw.len() < 33 || raw.get(..5) != Some(b"GESC\x02") {
            return Err(std::io::Error::other("invalid snapshot header"));
        }
        let ttl = u128::from_le_bytes(
            raw[5..21]
                .try_into()
                .map_err(|_| std::io::Error::other("invalid ttl"))?,
        );
        let age = u64::from_le_bytes(
            raw[21..29]
                .try_into()
                .map_err(|_| std::io::Error::other("invalid age"))?,
        );
        if ttl != self.existence_ttl.as_millis()
            || age
                != self
                    .consider_expired_after
                    .map_or(u64::MAX, |value| value.as_secs())
        {
            return Err(std::io::Error::other("snapshot expiry policy differs"));
        }
        let count = u32::from_le_bytes(
            raw[29..33]
                .try_into()
                .map_err(|_| std::io::Error::other("invalid count"))?,
        ) as usize;
        if count > capacity
            || count.checked_mul(48).and_then(|n| n.checked_add(33)) != Some(raw.len())
        {
            return Err(std::io::Error::other("invalid snapshot size"));
        }
        let mut entries = Vec::with_capacity(count);
        for row in raw[33..].chunks_exact(48) {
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
        if (state.generation, state.revision) != epoch {
            return Ok(());
        }
        // LRU iteration exports newest first; restore in reverse.
        for (digest, expiry) in entries.into_iter().rev() {
            state.entries.put(digest, expiry);
        }
        Ok(())
    }

    pub(crate) fn compute_expiry(
        &self,
        last_modified: Option<Timestamp>,
        now: Timestamp,
    ) -> Timestamp {
        let ttl_deadline = now + self.existence_ttl;
        match (self.consider_expired_after, last_modified) {
            (Some(age), Some(modified)) => ttl_deadline.min(modified + age),
            _ => ttl_deadline,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn expiry_age(secs: u64) -> Result<ExpiryAge, Box<dyn std::error::Error>> {
        Ok(ExpiryAge::try_from(
            gang_types::NonZeroDuration::from_secs(secs),
        )?)
    }

    #[test]
    fn snapshot_round_trip_filters_expired_and_skips_clean() -> TestResult {
        let cap = NonZeroUsize::MIN.saturating_add(2);
        let cache = S3ExistenceCache::with_bounds(cap, Duration::from_secs(10), None);
        let now = Timestamp::from_unix_millis(1_000_000);
        let stale = Digest::from_bytes(b"stale");
        let fresh = Digest::from_bytes(b"fresh");
        cache.record_write(stale, now, now, cache.generation(), None);
        cache.record_write(
            fresh,
            now + Duration::from_secs(5),
            now + Duration::from_secs(5),
            cache.generation(),
            None,
        );
        let (snapshot, revision) = cache
            .snapshot(now + Duration::from_secs(10))?
            .ok_or("missing snapshot")?;
        cache.saved(revision);
        assert!(cache.snapshot(now)?.is_none());
        let restored = S3ExistenceCache::with_bounds(cap, Duration::from_secs(10), None);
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
        let wrong_version = zstd::stream::encode_all(&b"GESC\x03\0\0\0\0"[..], 1)?;
        assert!(
            restored
                .restore(&wrong_version, now, restored.restore_epoch())
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn corrupt_or_oversized_snapshot_never_partially_imports() -> TestResult {
        let cache = S3ExistenceCache::with_bounds(NonZeroUsize::MIN, Duration::from_hours(1), None);
        let now = Timestamp::from_unix_millis(1_000_000);
        let mut raw = Vec::from(&b"GESC\x01\x02\0\0\0"[..]);
        raw.extend_from_slice(&[0; 96]);
        let oversized = zstd::stream::encode_all(raw.as_slice(), 1)?;
        assert!(
            cache
                .restore(&oversized, now, cache.restore_epoch())
                .is_err()
        );
        let mut truncated = Vec::from(&b"GESC\x01\x01\0\0\0"[..]);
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
        let cache = S3ExistenceCache::with_bounds(NonZeroUsize::MIN, Duration::from_hours(1), None);
        let now = Timestamp::from_unix_millis(1_000_000);
        let digest = Digest::from_bytes(b"stale");
        cache.record_write(digest, now, now, cache.generation(), None);
        let (snapshot, _) = cache.snapshot(now)?.ok_or("missing snapshot")?;
        let restored =
            S3ExistenceCache::with_bounds(NonZeroUsize::MIN, Duration::from_hours(1), None);
        let epoch = restored.restore_epoch();
        restored.invalidate(&digest);
        restored.restore(&snapshot, now, epoch)?;
        assert!(!restored.contains_fresh(&digest, now));
        Ok(())
    }

    #[test]
    fn snapshot_rejects_tightened_policy_and_impossible_expiry() -> TestResult {
        let now = Timestamp::from_unix_millis(1_000_000);
        let original =
            S3ExistenceCache::with_bounds(NonZeroUsize::MIN, Duration::from_hours(1), None);
        let digest = Digest::from_bytes(b"old policy");
        original.record_write(digest, now, now, original.generation(), None);
        let (snapshot, _) = original.snapshot(now)?.ok_or("missing snapshot")?;
        let tightened =
            S3ExistenceCache::with_bounds(NonZeroUsize::MIN, Duration::from_secs(10), None);
        assert!(
            tightened
                .restore(&snapshot, now, tightened.restore_epoch())
                .is_err()
        );
        assert!(!tightened.contains_fresh(&digest, now));
        let aged = S3ExistenceCache::with_bounds(
            NonZeroUsize::MIN,
            Duration::from_hours(1),
            Some(expiry_age(60)?),
        );
        assert!(aged.restore(&snapshot, now, aged.restore_epoch()).is_err());
        let mut raw = zstd::stream::decode_all(snapshot.as_slice())?;
        let expiry = raw.get_mut(73..81).ok_or("missing expiry")?;
        expiry.copy_from_slice(&u64::MAX.to_le_bytes());
        let invalid = zstd::stream::encode_all(raw.as_slice(), 1)?;
        let target =
            S3ExistenceCache::with_bounds(NonZeroUsize::MIN, Duration::from_hours(1), None);
        assert!(
            target
                .restore(&invalid, now, target.restore_epoch())
                .is_err()
        );
        assert!(!target.contains_fresh(&digest, now));
        Ok(())
    }

    #[test]
    fn ttl_expires_entries_when_consider_expired_after_is_unset() {
        let cap = NonZeroUsize::MIN.saturating_add(15);
        let cache = S3ExistenceCache::with_bounds(cap, Duration::from_mins(5), None);
        let digest = Digest::from_bytes(b"ttl-only");
        let t0 = Timestamp::from_unix_millis(1_000_000);

        cache.record_write(digest, t0, t0, cache.generation(), None);
        assert!(cache.contains_fresh(&digest, t0));
        assert!(cache.contains_fresh(
            &digest,
            t0 + Duration::from_mins(5) - Duration::from_millis(1)
        ));
        assert!(!cache.contains_fresh(&digest, t0 + Duration::from_mins(5)));
    }

    #[test]
    fn expiry_is_clamped_to_last_modified_plus_consider_expired_after() -> TestResult {
        let cap = NonZeroUsize::MIN.saturating_add(15);
        let cache =
            S3ExistenceCache::with_bounds(cap, Duration::from_hours(1), Some(expiry_age(600)?));
        let digest = Digest::from_bytes(b"clamped");
        let last_modified = Timestamp::from_unix_millis(1_000_000);
        // Object is already 500s old at head time: remaining age is 100s < 1h TTL.
        let head_now = last_modified + Duration::from_secs(500);

        cache.record_head(digest, Some(last_modified), head_now, cache.generation());
        assert!(cache.contains_fresh(&digest, head_now + Duration::from_secs(99)));
        assert!(!cache.contains_fresh(&digest, head_now + Duration::from_secs(100)));
        Ok(())
    }

    #[test]
    fn expiry_is_clamped_to_now_plus_ttl_when_object_age_is_longer() -> TestResult {
        let cap = NonZeroUsize::MIN.saturating_add(15);
        let cache =
            S3ExistenceCache::with_bounds(cap, Duration::from_mins(1), Some(expiry_age(3_600)?));
        let digest = Digest::from_bytes(b"ttl-shorter");
        let last_modified = Timestamp::from_unix_millis(1_000_000);
        let head_now = last_modified + Duration::from_secs(10);

        cache.record_head(digest, Some(last_modified), head_now, cache.generation());
        assert!(cache.contains_fresh(&digest, head_now + Duration::from_secs(59)));
        assert!(!cache.contains_fresh(&digest, head_now + Duration::from_mins(1)));
        Ok(())
    }

    #[test]
    fn already_expired_head_is_not_cached_and_evicts_prior_entry() -> TestResult {
        let cap = NonZeroUsize::MIN.saturating_add(15);
        let cache =
            S3ExistenceCache::with_bounds(cap, Duration::from_hours(1), Some(expiry_age(60)?));
        let digest = Digest::from_bytes(b"already-expired");
        let t0 = Timestamp::from_unix_millis(1_000_000);

        cache.record_write(digest, t0, t0, cache.generation(), None);
        assert!(cache.contains_fresh(&digest, t0));

        // Recording a stale head removes any prior entry.
        cache.record_head(
            digest,
            Some(t0),
            t0 + Duration::from_mins(1),
            cache.generation(),
        );
        assert!(!cache.contains_fresh(&digest, t0));
        Ok(())
    }

    #[test]
    fn invalidate_removes_entry_and_capacity_evicts_lru() {
        let cap = NonZeroUsize::MIN.saturating_add(1); // capacity = 2
        let cache = S3ExistenceCache::with_bounds(cap, Duration::from_hours(1), None);
        let d1 = Digest::from_bytes(b"d1");
        let d2 = Digest::from_bytes(b"d2");
        let d3 = Digest::from_bytes(b"d3");
        let now = Timestamp::from_unix_millis(1_000_000);

        cache.record_write(d1, now, now, cache.generation(), None);
        cache.record_write(d2, now, now, cache.generation(), None);
        // Touch d1 so d2 becomes LRU.
        assert!(cache.contains_fresh(&d1, now));
        cache.record_write(d3, now, now, cache.generation(), None);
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
            None,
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
            cache.record_write(digest, now, now, cache.generation(), Some(bytes));
        }
        let generation = cache.generation();
        cache.invalidate_many(&[]);
        assert_eq!(cache.generation(), generation);
        cache.invalidate_many(&[first, second]);
        assert_eq!(cache.generation(), generation + 1);
        for digest in [first, second] {
            assert!(!cache.contains_fresh(&digest, now));
            assert!(small.get(&digest, now).is_none());
        }
        assert!(cache.contains_fresh(&retained, now));
        assert!(small.get(&retained, now).is_some());
    }
}
