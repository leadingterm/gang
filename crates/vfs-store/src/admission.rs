//! Resident space held by transfers before they publish to the cache index.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::Mutex;

use crate::lru::IndexKey;

#[derive(Debug, Default)]
struct Counts {
    reserved: AtomicU64,
    oversized: AtomicU64,
    resident_full: AtomicU64,
    scratch_full: AtomicU64,
}

/// Read-only handle to resident admission accounting, independent of the store lifetime.
#[derive(Clone, Debug, Default)]
pub struct ResidentAdmissionMetrics(Arc<Counts>);

/// Current logical reservation and cumulative resident admission refusals.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ResidentAdmissionStats {
    /// Bytes held for in-flight publications, not yet resident in the index.
    pub reserved_bytes: u64,
    /// Objects larger than the entire resident capacity.
    pub oversized: u64,
    /// Objects refused because resident pins or other reservations occupied the space.
    pub resident_full: u64,
    /// Objects refused by the physical scratch quota.
    pub scratch_full: u64,
}

impl ResidentAdmissionMetrics {
    /// Reads the current gauge and monotonic counters.
    #[must_use]
    pub fn sample(&self) -> ResidentAdmissionStats {
        ResidentAdmissionStats {
            reserved_bytes: self.reserved_bytes(),
            oversized: self.0.oversized.load(Ordering::Relaxed),
            resident_full: self.0.resident_full.load(Ordering::Relaxed),
            scratch_full: self.0.scratch_full.load(Ordering::Relaxed),
        }
    }

    fn reserved_bytes(&self) -> u64 {
        self.0.reserved.load(Ordering::Relaxed)
    }

    pub(crate) fn oversized(&self) {
        self.0.oversized.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn resident_full(&self) {
        self.0.resident_full.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn scratch_full(&self) {
        self.0.scratch_full.fetch_add(1, Ordering::Relaxed);
    }
}

struct Reserved {
    revoked: Arc<AtomicBool>,
    bytes: u64,
}

pub(crate) struct Admission<Key: IndexKey> {
    by_key: HashMap<Key, Reserved>,
    pub(crate) metrics: ResidentAdmissionMetrics,
}

impl<Key: IndexKey> Admission<Key> {
    pub(crate) fn new() -> Self {
        Self {
            by_key: HashMap::new(),
            metrics: ResidentAdmissionMetrics::default(),
        }
    }

    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.metrics.reserved_bytes()
    }

    pub(crate) fn reserve(
        &mut self,
        publication: &Arc<Mutex<Self>>,
        key: Key,
        bytes: u64,
    ) -> ResidentReservation<Key> {
        let revoked = (bytes > 0).then(|| {
            let entry = self.by_key.entry(key).or_insert_with(|| Reserved {
                revoked: Arc::new(AtomicBool::new(false)),
                bytes: 0,
            });
            entry.bytes += bytes;
            self.metrics.0.reserved.fetch_add(bytes, Ordering::Relaxed);
            Arc::clone(&entry.revoked)
        });
        ResidentReservation {
            publication: Arc::clone(publication),
            key,
            revoked,
            bytes,
        }
    }

    pub(crate) fn revoke(&mut self, key: Key) {
        if let Some(entry) = self.by_key.remove(&key) {
            entry.revoked.store(true, Ordering::Release);
            self.metrics
                .0
                .reserved
                .fetch_sub(entry.bytes, Ordering::Relaxed);
        }
    }

    fn release(&mut self, key: Key, revoked: &Arc<AtomicBool>, bytes: u64) {
        let Some(entry) = self.by_key.get_mut(&key) else {
            return;
        };
        if !Arc::ptr_eq(&entry.revoked, revoked) {
            return;
        }
        entry.bytes -= bytes;
        self.metrics.0.reserved.fetch_sub(bytes, Ordering::Relaxed);
        if entry.bytes == 0 {
            self.by_key.remove(&key);
        }
    }
}

pub(crate) struct ResidentReservation<Key: IndexKey> {
    publication: Arc<Mutex<Admission<Key>>>,
    key: Key,
    revoked: Option<Arc<AtomicBool>>,
    bytes: u64,
}

impl<Key: IndexKey> ResidentReservation<Key> {
    pub(crate) fn release(&mut self, publication: &mut Admission<Key>) {
        if let Some(revoked) = self.revoked.take() {
            publication.release(self.key, &revoked, self.bytes);
        }
    }
}

impl<Key: IndexKey> Drop for ResidentReservation<Key> {
    fn drop(&mut self) {
        if let Some(revoked) = self.revoked.take()
            && !revoked.load(Ordering::Acquire)
        {
            self.publication.lock().release(self.key, &revoked, self.bytes);
        }
    }
}
