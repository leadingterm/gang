//! Resident space held by transfers before they publish to the cache index.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;

use crate::lru::IndexKey;

#[derive(Default)]
struct Counts {
    stores: Mutex<Vec<Weak<AtomicU64>>>,
    oversized: AtomicU64,
    resident_full: AtomicU64,
    scratch_full: AtomicU64,
    upload_scratch_full: AtomicU64,
    key_reserved: AtomicU64,
    observer: Option<Box<RefusalObserver>>,
}

type RefusalObserver = dyn Fn(Refusal) + Send + Sync;

impl fmt::Debug for Counts {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Counts")
            .field("oversized", &self.oversized)
            .field("resident_full", &self.resident_full)
            .field("scratch_full", &self.scratch_full)
            .field("upload_scratch_full", &self.upload_scratch_full)
            .field("key_reserved", &self.key_reserved)
            .field("observed", &self.observer.is_some())
            .finish_non_exhaustive()
    }
}

/// Why a resident or scratch reservation was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    /// The object is larger than the entire resident capacity.
    Oversized,
    /// Resident pins or other reservations occupied the space.
    ResidentFull,
    /// The same key already has a resident reservation.
    KeyReserved,
    /// A fetch waited for physical scratch space and was refused.
    ScratchFull,
    /// The physical scratch quota refused an upload immediately.
    UploadScratchFull,
}

impl Refusal {
    /// Stable `snake_case` name of the refusal reason.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Oversized => "oversized",
            Self::ResidentFull => "resident_full",
            Self::KeyReserved => "key_reserved",
            Self::ScratchFull => "scratch_full",
            Self::UploadScratchFull => "upload_scratch_full",
        }
    }
}

/// Shared handle to resident admission accounting, independent of the store lifetime.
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
    /// Fetches refused after waiting for physical scratch space.
    pub scratch_full: u64,
    /// Uploads refused immediately by the physical scratch quota.
    pub upload_scratch_full: u64,
    /// Uploads refused because the same key already has a resident reservation.
    pub key_reserved: u64,
}

impl ResidentAdmissionMetrics {
    /// Reads the current gauge and monotonic counters.
    #[must_use]
    pub fn sample(&self) -> ResidentAdmissionStats {
        ResidentAdmissionStats {
            reserved_bytes: self
                .0
                .stores
                .lock()
                .iter()
                .filter_map(Weak::upgrade)
                .map(|store| store.load(Ordering::Relaxed))
                .fold(0, u64::saturating_add),
            oversized: self.0.oversized.load(Ordering::Relaxed),
            resident_full: self.0.resident_full.load(Ordering::Relaxed),
            scratch_full: self.0.scratch_full.load(Ordering::Relaxed),
            upload_scratch_full: self.0.upload_scratch_full.load(Ordering::Relaxed),
            key_reserved: self.0.key_reserved.load(Ordering::Relaxed),
        }
    }

    fn register_store(&self) -> Arc<AtomicU64> {
        let reserved = Arc::new(AtomicU64::new(0));
        let mut stores = self.0.stores.lock();
        stores.retain(|store| store.strong_count() != 0);
        stores.push(Arc::downgrade(&reserved));
        reserved
    }

    /// Counts refusals and reports each one to `observer` synchronously, on the refusing
    /// thread, exactly once. The observer must not block.
    #[must_use]
    pub fn with_refusal_observer(observer: impl Fn(Refusal) + Send + Sync + 'static) -> Self {
        Self(Arc::new(Counts {
            observer: Some(Box::new(observer)),
            ..Counts::default()
        }))
    }

    pub(crate) fn refuse(&self, refusal: Refusal) {
        let count = match refusal {
            Refusal::Oversized => &self.0.oversized,
            Refusal::ResidentFull => &self.0.resident_full,
            Refusal::KeyReserved => &self.0.key_reserved,
            Refusal::ScratchFull => &self.0.scratch_full,
            Refusal::UploadScratchFull => &self.0.upload_scratch_full,
        };
        count.fetch_add(1, Ordering::Relaxed);
        if let Some(observer) = &self.0.observer {
            observer(refusal);
        }
    }
}

struct Reserved {
    revoked: Arc<AtomicBool>,
    bytes: u64,
}

pub(crate) struct Admission<Key: IndexKey> {
    by_key: HashMap<Key, Reserved>,
    reserved: Arc<AtomicU64>,
}

impl<Key: IndexKey> Admission<Key> {
    pub(crate) fn new(metrics: &ResidentAdmissionMetrics) -> Self {
        Self {
            by_key: HashMap::new(),
            reserved: metrics.register_store(),
        }
    }

    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.reserved.load(Ordering::Relaxed)
    }

    pub(crate) fn contains(&self, key: &Key) -> bool {
        self.by_key.contains_key(key)
    }

    pub(crate) fn reserve(
        &mut self,
        admission: &Arc<Mutex<Self>>,
        key: Key,
        bytes: u64,
    ) -> ResidentReservation<Key> {
        let revoked = (bytes > 0).then(|| {
            let entry = self.by_key.entry(key).or_insert_with(|| Reserved {
                revoked: Arc::new(AtomicBool::new(false)),
                bytes: 0,
            });
            entry.bytes += bytes;
            self.reserved.fetch_add(bytes, Ordering::Relaxed);
            Arc::clone(&entry.revoked)
        });
        ResidentReservation {
            admission: Arc::clone(admission),
            key,
            revoked,
            bytes,
        }
    }

    pub(crate) fn revoke(&mut self, key: Key) {
        if let Some(entry) = self.by_key.remove(&key) {
            entry.revoked.store(true, Ordering::Release);
            self.reserved.fetch_sub(entry.bytes, Ordering::Relaxed);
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
        self.reserved.fetch_sub(bytes, Ordering::Relaxed);
        if entry.bytes == 0 {
            self.by_key.remove(&key);
        }
    }
}

pub(crate) struct ResidentReservation<Key: IndexKey> {
    admission: Arc<Mutex<Admission<Key>>>,
    key: Key,
    revoked: Option<Arc<AtomicBool>>,
    bytes: u64,
}

impl<Key: IndexKey> ResidentReservation<Key> {
    pub(crate) fn release(&mut self, admission: &mut Admission<Key>) {
        if let Some(revoked) = self.revoked.take() {
            admission.release(self.key, &revoked, self.bytes);
        }
    }
}

impl<Key: IndexKey> Drop for ResidentReservation<Key> {
    fn drop(&mut self) {
        if let Some(revoked) = self.revoked.take()
            && !revoked.load(Ordering::Acquire)
        {
            self.admission
                .lock()
                .release(self.key, &revoked, self.bytes);
        }
    }
}
