//! Byte-bounded, expiring cache for small verified blobs.

use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use gang_clock::Timestamp;
use gang_types::Digest;
use lru::LruCache;
use parking_lot::Mutex;

/// Estimated index and allocation overhead per resident entry.
// Covers hash bucket over-allocation, including small-table rounding.
const INDEX_OVERHEAD_BYTES: u64 = 512;
const NODE_OVERHEAD_BYTES: u64 = 128;
const ENTRY_OVERHEAD_BYTES: u64 = INDEX_OVERHEAD_BYTES + NODE_OVERHEAD_BYTES;

/// Counts cache hits, misses and capacity evictions.
#[derive(Debug, Default)]
pub struct SmallBlobStats {
    /// Fresh entries returned.
    pub hits: AtomicU64,
    /// Entries absent or expired.
    pub misses: AtomicU64,
    /// Entries removed to make room.
    pub evictions: AtomicU64,
}

#[derive(Debug)]
struct State {
    entries: LruCache<Digest, (Bytes, Timestamp)>,
    bytes: u64,
    peak_entries: usize,
}

/// An LRU bounded by resident payload and entry charges; only verified bytes may be inserted.
#[derive(Debug)]
pub struct SmallBlobCache {
    capacity_bytes: u64,
    max_blob_bytes: u64,
    max_entries: usize,
    state: Mutex<State>,
    /// Cache activity counters.
    pub stats: SmallBlobStats,
}

impl SmallBlobCache {
    /// Creates a cache; zero capacity disables admission.
    #[must_use]
    pub fn new(capacity_bytes: u64, max_blob_bytes: u64) -> Self {
        Self {
            capacity_bytes,
            max_blob_bytes,
            max_entries: usize::try_from(capacity_bytes / ENTRY_OVERHEAD_BYTES)
                .unwrap_or(usize::MAX),
            state: Mutex::new(State {
                entries: LruCache::unbounded(),
                bytes: 0,
                peak_entries: 0,
            }),
            stats: SmallBlobStats::default(),
        }
    }

    /// Whether a blob can be admitted.
    #[must_use]
    pub const fn admits(&self, size: u64) -> bool {
        size > 0 && size <= self.largest_admitted()
    }

    /// The largest blob [`Self::admits`] accepts; zero when the cache admits nothing.
    #[must_use]
    pub const fn largest_admitted(&self) -> u64 {
        let fits = self.capacity_bytes.saturating_sub(ENTRY_OVERHEAD_BYTES);
        if self.max_blob_bytes < fits {
            self.max_blob_bytes
        } else {
            fits
        }
    }

    /// Returns a fresh entry, updating its recency.
    pub fn get(&self, digest: &Digest, now: Timestamp) -> Option<Bytes> {
        let mut state = self.state.lock();
        let found = state
            .entries
            .get(digest)
            .filter(|(_, expiry)| now < *expiry)
            .map(|(bytes, _)| bytes.clone());
        if found.is_some() {
            self.stats.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            if let Some((bytes, _)) = state.entries.pop(digest) {
                state.bytes -= bytes.len() as u64 + NODE_OVERHEAD_BYTES;
            }
            self.stats.misses.fetch_add(1, Ordering::Relaxed);
        }
        found
    }

    /// Removes an entry known to be stale.
    pub fn invalidate(&self, digest: &Digest) {
        let mut state = self.state.lock();
        if let Some((bytes, _)) = state.entries.pop(digest) {
            state.bytes -= bytes.len() as u64 + NODE_OVERHEAD_BYTES;
        }
    }

    /// Shortens an existing entry's expiry to `expires_at`, evicting it if already expired at `now`.
    pub fn clamp_expiry(&self, digest: &Digest, expires_at: Timestamp, now: Timestamp) {
        let mut state = self.state.lock();
        if expires_at <= now {
            if let Some((bytes, _)) = state.entries.pop(digest) {
                state.bytes -= bytes.len() as u64 + NODE_OVERHEAD_BYTES;
            }
            return;
        }
        if let Some((_, existing)) = state.entries.peek_mut(digest)
            && expires_at < *existing
        {
            *existing = expires_at;
        }
    }

    /// Inserts verified bytes if fresh and within the limits.
    pub fn insert(&self, digest: Digest, bytes: &[u8], expires_at: Timestamp, now: Timestamp) {
        if !self.admits(digest.size()) || digest.size() != bytes.len() as u64 || expires_at <= now {
            return;
        }
        let charge = digest.size() + NODE_OVERHEAD_BYTES;
        let mut state = self.state.lock();
        if let Some((old, _)) = state.entries.pop(&digest) {
            state.bytes -= old.len() as u64 + NODE_OVERHEAD_BYTES;
        }
        loop {
            let entries = state.entries.len().saturating_add(1);
            let peak = state.peak_entries.max(entries);
            let index_charge = u64::try_from(peak)
                .unwrap_or(u64::MAX)
                .saturating_mul(INDEX_OVERHEAD_BYTES);
            let total = state
                .bytes
                .saturating_add(charge)
                .saturating_add(index_charge);
            if entries <= self.max_entries && total <= self.capacity_bytes {
                state.peak_entries = peak;
                break;
            }
            let Some((_, (old, _))) = state.entries.pop_lru() else {
                return;
            };
            state.bytes -= old.len() as u64 + NODE_OVERHEAD_BYTES;
            self.stats.evictions.fetch_add(1, Ordering::Relaxed);
        }
        // Bytes does not expose its backing allocation's size, so make a tightly sized copy.
        let bytes = Bytes::copy_from_slice(bytes);
        state.bytes += charge;
        state.entries.put(digest, (bytes, expires_at));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lru_capacity_and_expiry() {
        let cache = SmallBlobCache::new(2 * (ENTRY_OVERHEAD_BYTES + 2), 3);
        let now = Timestamp::from_unix_millis(1);
        let expiry = Timestamp::from_unix_millis(2);
        let a = Digest::from_bytes(b"aa");
        let b = Digest::from_bytes(b"bb");
        let c = Digest::from_bytes(b"cc");
        cache.insert(a, b"aa", expiry, now);
        cache.insert(b, b"bb", expiry, now);
        assert!(cache.get(&a, now).is_some());
        cache.insert(c, b"cc", expiry, now);
        assert!(cache.get(&b, now).is_none());
        assert!(cache.get(&a, expiry).is_none());
        assert!(cache.get(&c, now).is_some());
        assert_eq!(cache.stats.evictions.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn small_entries_are_charged_and_slices_do_not_retain_large_backings() {
        let cache = SmallBlobCache::new(ENTRY_OVERHEAD_BYTES + 4, 4);
        let now = Timestamp::UNIX_EPOCH;
        let expiry = Timestamp::from_unix_millis(1);
        let backing = Bytes::from(vec![7; 4096]);
        let slice = backing.slice(..4);
        let digest = Digest::from_bytes(&slice);
        cache.insert(digest, &slice, expiry, now);
        let cached = cache.get(&digest, now).expect("entry admitted");
        assert_eq!(cached, slice);
        assert_ne!(cached.as_ptr(), slice.as_ptr());
        let second = Digest::from_bytes(b"abcd");
        cache.insert(second, b"abcd", expiry, now);
        assert!(cache.get(&digest, now).is_none());
        assert!(cache.get(&second, now).is_some());
    }

    #[test]
    fn retained_index_is_charged_after_eviction() {
        let capacity = 4 * (ENTRY_OVERHEAD_BYTES + 4);
        let cache = SmallBlobCache::new(capacity, capacity);
        let now = Timestamp::UNIX_EPOCH;
        let expiry = Timestamp::from_unix_millis(1);
        for value in 0_u32..4 {
            let bytes = value.to_le_bytes();
            cache.insert(Digest::from_bytes(&bytes), &bytes, expiry, now);
        }
        let large = vec![9; 700];
        cache.insert(Digest::from_bytes(&large), &large, expiry, now);
        let state = cache.state.lock();
        let retained = state.bytes + state.peak_entries as u64 * INDEX_OVERHEAD_BYTES;
        assert!(
            retained <= capacity,
            "retained charge {retained} exceeds {capacity}"
        );
        assert_eq!(state.peak_entries, 4);
        assert!(state.entries.peek(&Digest::from_bytes(&large)).is_none());
    }
}
