//! Byte-bounded, expiring cache for small verified blobs.

use std::fmt;
use std::sync::Arc;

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

/// What happened to one lookup or insertion, reported to the cache's observer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SmallBlobEvent {
    /// A fresh entry was returned.
    Hit,
    /// There was no entry.
    Absent,
    /// There was an entry, past its expiry; it was removed.
    Expired,
    /// An entry was removed to make room.
    Evicted,
}

impl SmallBlobEvent {
    /// The value of the `result` attribute that names a lookup's outcome in metrics; `None` for an
    /// eviction, which is not a lookup.
    #[must_use]
    pub const fn lookup(self) -> Option<&'static str> {
        match self {
            Self::Hit => Some("hit"),
            Self::Absent => Some("absent"),
            Self::Expired => Some("expired"),
            Self::Evicted => None,
        }
    }
}

type Observer = Arc<dyn Fn(SmallBlobEvent) + Send + Sync>;

#[derive(Debug)]
struct State {
    entries: LruCache<Digest, (Bytes, Timestamp)>,
    bytes: u64,
    peak_entries: usize,
}

/// An LRU bounded by resident payload and entry charges; only verified bytes may be inserted.
pub struct SmallBlobCache {
    capacity_bytes: u64,
    max_blob_bytes: u64,
    max_entries: usize,
    state: Mutex<State>,
    /// Told of every lookup's outcome and every eviction, after the cache's lock is released.
    observer: Option<Observer>,
}

impl fmt::Debug for SmallBlobCache {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SmallBlobCache")
            .field("capacity_bytes", &self.capacity_bytes)
            .field("max_blob_bytes", &self.max_blob_bytes)
            .finish_non_exhaustive()
    }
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
            observer: None,
        }
    }

    /// Calls `observer` for every lookup's outcome and every eviction.
    #[must_use]
    pub fn observing(mut self, observer: impl Fn(SmallBlobEvent) + Send + Sync + 'static) -> Self {
        self.observer = Some(Arc::new(observer));
        self
    }

    /// Bytes the cache charges against its capacity: entries, their overhead, and the index at its
    /// high-water mark.
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        let state = self.state.lock();
        state.bytes.saturating_add(
            u64::try_from(state.peak_entries)
                .unwrap_or(u64::MAX)
                .saturating_mul(INDEX_OVERHEAD_BYTES),
        )
    }

    fn observe(&self, event: SmallBlobEvent) {
        if let Some(observer) = &self.observer {
            observer(event);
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
        let (found, event) = match state.entries.get(digest) {
            Some((bytes, expiry)) if now < *expiry => (Some(bytes.clone()), SmallBlobEvent::Hit),
            Some(_) => (None, SmallBlobEvent::Expired),
            None => (None, SmallBlobEvent::Absent),
        };
        if event == SmallBlobEvent::Expired
            && let Some((bytes, _)) = state.entries.pop(digest)
        {
            state.bytes -= bytes.len() as u64 + NODE_OVERHEAD_BYTES;
        }
        drop(state);
        self.observe(event);
        found
    }

    /// Returns a fresh entry without reporting a lookup or updating its recency. An entry past its
    /// expiry is removed, as [`Self::get`] would.
    pub fn peek(&self, digest: &Digest, now: Timestamp) -> Option<Bytes> {
        let mut state = self.state.lock();
        match state.entries.peek(digest) {
            Some((bytes, expiry)) if now < *expiry => Some(bytes.clone()),
            Some(_) => {
                if let Some((bytes, _)) = state.entries.pop(digest) {
                    state.bytes -= bytes.len() as u64 + NODE_OVERHEAD_BYTES;
                }
                None
            }
            None => None,
        }
    }

    /// Whether a fresh entry is held, for a caller that wants to know and not to read: it is no
    /// lookup, so it is not reported to the observer, copies nothing and leaves the entry's
    /// recency alone. An entry past its expiry is removed, as [`Self::get`] would.
    ///
    /// A blob that a client's existence check finds here is read next only if a worker lacks it,
    /// and that read marks it recently used; the check itself says nothing the read will not.
    pub fn contains_fresh(&self, digest: &Digest, now: Timestamp) -> bool {
        let mut state = self.state.lock();
        match state.entries.peek(digest) {
            Some((_, expiry)) if now < *expiry => true,
            Some(_) => {
                if let Some((bytes, _)) = state.entries.pop(digest) {
                    state.bytes -= bytes.len() as u64 + NODE_OVERHEAD_BYTES;
                }
                false
            }
            None => false,
        }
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
        let mut evicted = 0_usize;
        let mut fits = true;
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
                fits = false;
                break;
            };
            state.bytes -= old.len() as u64 + NODE_OVERHEAD_BYTES;
            evicted += 1;
        }
        if fits {
            // Bytes does not expose its backing allocation's size, so make a tightly sized copy.
            state.bytes += charge;
            state
                .entries
                .put(digest, (Bytes::copy_from_slice(bytes), expires_at));
        }
        drop(state);
        for _ in 0..evicted {
            self.observe(SmallBlobEvent::Evicted);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A cache whose events are kept, in order.
    fn observed(
        capacity_bytes: u64,
        max_blob_bytes: u64,
    ) -> (SmallBlobCache, Arc<Mutex<Vec<SmallBlobEvent>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let cache = SmallBlobCache::new(capacity_bytes, max_blob_bytes).observing({
            let events = Arc::clone(&events);
            move |event| events.lock().push(event)
        });
        (cache, events)
    }

    #[test]
    fn lru_capacity_and_expiry() {
        let (cache, events) = observed(2 * (ENTRY_OVERHEAD_BYTES + 2), 3);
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
        assert_eq!(
            *events.lock(),
            [
                SmallBlobEvent::Hit,
                SmallBlobEvent::Evicted,
                SmallBlobEvent::Absent,
                SmallBlobEvent::Expired,
                SmallBlobEvent::Hit,
            ]
        );
    }

    #[test]
    fn asking_whether_a_blob_is_held_is_no_lookup_and_no_use() {
        let (cache, events) = observed(2 * (ENTRY_OVERHEAD_BYTES + 2), 3);
        let now = Timestamp::from_unix_millis(1);
        let expiry = Timestamp::from_unix_millis(2);
        let (a, b, c) = (
            Digest::from_bytes(b"aa"),
            Digest::from_bytes(b"bb"),
            Digest::from_bytes(b"cc"),
        );
        cache.insert(a, b"aa", expiry, now);
        cache.insert(b, b"bb", expiry, now);

        assert!(cache.contains_fresh(&a, now));
        assert!(!cache.contains_fresh(&c, now));
        assert!(
            events.lock().is_empty(),
            "neither answer is a lookup: nothing is reported"
        );
        cache.insert(c, b"cc", expiry, now);
        assert!(
            !cache.contains_fresh(&a, now),
            "asking did not make `a` recently used: it was the one pushed out"
        );
        assert!(cache.contains_fresh(&b, now));

        assert!(!cache.contains_fresh(&b, expiry), "past its expiry");
        assert_eq!(
            cache.resident_bytes(),
            ENTRY_OVERHEAD_BYTES + 2 + INDEX_OVERHEAD_BYTES,
            "the expired entry was released, the index charge stays"
        );
    }

    #[test]
    fn peeking_returns_fresh_bytes_without_lookup_or_lru_promotion() {
        let (cache, events) = observed(2 * (ENTRY_OVERHEAD_BYTES + 2), 3);
        let now = Timestamp::from_unix_millis(1);
        let expiry = Timestamp::from_unix_millis(2);
        let (a, b, c) = (
            Digest::from_bytes(b"aa"),
            Digest::from_bytes(b"bb"),
            Digest::from_bytes(b"cc"),
        );
        cache.insert(a, b"aa", expiry, now);
        cache.insert(b, b"bb", expiry, now);

        assert_eq!(cache.peek(&a, now), Some(Bytes::from_static(b"aa")));
        assert_eq!(cache.peek(&c, now), None);
        assert!(
            events.lock().is_empty(),
            "peeking must not report lookup events"
        );

        cache.insert(c, b"cc", expiry, now);
        assert_eq!(
            cache.peek(&a, now),
            None,
            "peeking `a` must not promote it ahead of `b`"
        );
        assert_eq!(cache.peek(&b, now), Some(Bytes::from_static(b"bb")));

        assert_eq!(cache.peek(&b, expiry), None, "past its expiry");
        assert_eq!(
            cache.resident_bytes(),
            ENTRY_OVERHEAD_BYTES + 2 + INDEX_OVERHEAD_BYTES,
            "expired entry released while index charge stays"
        );
        assert_eq!(
            *events.lock(),
            [SmallBlobEvent::Evicted],
            "only eviction from inserting `c` was observed"
        );
    }

    #[test]
    fn a_lookup_past_the_expiry_is_told_from_one_that_finds_nothing() {
        let (cache, events) = observed(ENTRY_OVERHEAD_BYTES + 4, 4);
        let now = Timestamp::from_unix_millis(1);
        let expiry = Timestamp::from_unix_millis(2);
        let digest = Digest::from_bytes(b"abcd");

        assert!(cache.get(&digest, now).is_none());
        cache.insert(digest, b"abcd", expiry, now);
        assert!(cache.get(&digest, expiry).is_none());
        assert!(
            cache.get(&digest, now).is_none(),
            "an expired entry is removed, so the next lookup finds nothing"
        );

        assert_eq!(
            *events.lock(),
            [
                SmallBlobEvent::Absent,
                SmallBlobEvent::Expired,
                SmallBlobEvent::Absent,
            ]
        );
        assert_eq!(
            cache.resident_bytes(),
            INDEX_OVERHEAD_BYTES,
            "only the index high-water mark stays charged"
        );
    }

    #[test]
    fn resident_bytes_are_what_the_cache_charges_against_its_capacity() {
        let cache = SmallBlobCache::new(4 * (ENTRY_OVERHEAD_BYTES + 4), 4);
        let now = Timestamp::UNIX_EPOCH;
        let expiry = Timestamp::from_unix_millis(1);
        assert_eq!(cache.resident_bytes(), 0);

        cache.insert(Digest::from_bytes(b"abcd"), b"abcd", expiry, now);
        assert_eq!(cache.resident_bytes(), ENTRY_OVERHEAD_BYTES + 4);

        cache.invalidate(&Digest::from_bytes(b"abcd"));
        assert_eq!(cache.resident_bytes(), INDEX_OVERHEAD_BYTES);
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
