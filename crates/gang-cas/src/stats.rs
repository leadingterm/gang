//! Atomic cache metrics and projections to `gang-spi` store statistics.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use gang_spi::{EngineStore, StoreKind, WorkerCacheStats};

use crate::lru::ShardedLru;

/// Atomic counters tracking reads, evictions, used bytes, and budget for a local CAS.
#[derive(Debug)]
pub struct CasStats {
    local_read_requests: AtomicU64,
    local_read_bytes: AtomicU64,
    slow_read_requests: AtomicU64,
    slow_read_bytes: AtomicU64,
    lru: Arc<ShardedLru>,
    budget_bytes: AtomicU64,
}

impl CasStats {
    /// Creates a zeroed [`CasStats`] configured with `budget_bytes`.
    #[must_use]
    pub(crate) fn new(budget_bytes: u64, lru: Arc<ShardedLru>) -> Self {
        Self {
            local_read_requests: AtomicU64::new(0),
            local_read_bytes: AtomicU64::new(0),
            slow_read_requests: AtomicU64::new(0),
            slow_read_bytes: AtomicU64::new(0),
            lru,
            budget_bytes: AtomicU64::new(budget_bytes),
        }
    }

    /// Records a local fast-store read (or direct filesystem materialization) of `bytes`.
    pub fn record_local_read(&self, bytes: u64) {
        self.local_read_requests.fetch_add(1, Ordering::Relaxed);
        self.local_read_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Records a slow-store (or bypass) read of `bytes`.
    pub fn record_slow_read(&self, bytes: u64) {
        self.slow_read_requests.fetch_add(1, Ordering::Relaxed);
        self.slow_read_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Returns the total local read requests recorded.
    #[must_use]
    pub fn local_read_requests(&self) -> u64 {
        self.local_read_requests.load(Ordering::Relaxed)
    }

    /// Returns the total local read bytes recorded.
    #[must_use]
    pub fn local_read_bytes(&self) -> u64 {
        self.local_read_bytes.load(Ordering::Relaxed)
    }

    /// Returns the total slow read requests recorded.
    #[must_use]
    pub fn slow_read_requests(&self) -> u64 {
        self.slow_read_requests.load(Ordering::Relaxed)
    }

    /// Returns the total slow read bytes recorded.
    #[must_use]
    pub fn slow_read_bytes(&self) -> u64 {
        self.slow_read_bytes.load(Ordering::Relaxed)
    }

    /// Returns the total number of evictions recorded.
    #[must_use]
    pub fn evictions(&self) -> u64 {
        self.lru.evictions()
    }

    /// Returns the total evicted bytes recorded.
    #[must_use]
    pub fn evicted_bytes(&self) -> u64 {
        self.lru.evicted_bytes()
    }

    /// Returns the current resident size in bytes.
    #[must_use]
    pub fn size_bytes(&self) -> u64 {
        self.lru.size_bytes()
    }

    /// Returns the configured budget in bytes.
    #[must_use]
    pub fn budget_bytes(&self) -> u64 {
        self.budget_bytes.load(Ordering::Relaxed)
    }

    /// Projects these counters into a [`WorkerCacheStats`] snapshot.
    #[must_use]
    pub fn worker_cache_stats(&self) -> WorkerCacheStats {
        WorkerCacheStats {
            local_read_requests: self.local_read_requests(),
            local_read_bytes: self.local_read_bytes(),
            slow_read_requests: self.slow_read_requests(),
            slow_read_bytes: self.slow_read_bytes(),
            evictions: self.evictions(),
            evicted_bytes: self.evicted_bytes(),
            size_bytes: self.size_bytes(),
            budget_bytes: self.budget_bytes(),
        }
    }

    /// Projects these counters into an [`EngineStore`] snapshot for `store`.
    #[must_use]
    pub fn engine_store(&self, store: StoreKind) -> EngineStore {
        EngineStore {
            store,
            used: self.size_bytes(),
            budget: self.budget_bytes(),
            evicted: self.evicted_bytes(),
        }
    }
}

impl From<&CasStats> for WorkerCacheStats {
    fn from(stats: &CasStats) -> Self {
        stats.worker_cache_stats()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use gang_types::Digest;

    use super::CasStats;
    use crate::lru::{BlobMode, CacheKey, ShardedLru};

    #[test]
    fn projections_follow_authoritative_index() {
        let lru = Arc::new(ShardedLru::new());
        let stats = CasStats::new(100, Arc::clone(&lru));
        let digest = Digest::from_bytes(b"resident");
        lru.insert(CacheKey::new(digest, BlobMode::Plain), digest.size());
        stats.record_local_read(3);
        assert_eq!(stats.worker_cache_stats().size_bytes, digest.size());
        assert_eq!(
            stats.engine_store(gang_spi::StoreKind::Content).used,
            digest.size()
        );
        lru.evict_unpinned_until(0);
        assert_eq!(stats.size_bytes(), 0);
        assert_eq!(stats.evictions(), 1);
        assert_eq!(stats.evicted_bytes(), digest.size());
        assert_eq!(stats.local_read_bytes(), 3);
    }
}
