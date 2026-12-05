use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use gang_clock::Clock;
use parking_lot::Mutex;
use tokio::sync::Notify;
use vfs_store::{Capacity, QuotaCharge};

type FreeBytes = dyn Fn(&Path) -> Option<u64> + Send + Sync;

struct Ledger {
    root: PathBuf,
    free_bytes: Box<FreeBytes>,
    state: Mutex<LedgerState>,
    changed: Notify,
}

#[derive(Default)]
struct LedgerState {
    attempt_promised: u64,
    attempt_pending: u64,
    attempt_owned: u64,
    store_pending: u64,
    store_owned: u64,
    store_peak: u64,
}

/// Coordinates admission promises and pending allocations on one scratch volume.
#[derive(Clone)]
pub struct ScratchLedger {
    ledger: Arc<Ledger>,
    wait: Option<(Arc<dyn Clock>, Duration)>,
}

impl ScratchLedger {
    /// Creates a ledger that probes available space on the volume containing `root`.
    #[must_use]
    pub fn new(root: PathBuf) -> Self {
        Self::with_probe(root, |path| {
            gang_os::fs::space(path)
                .ok()
                .map(|space| space.available.get())
        })
    }

    fn with_probe(
        root: PathBuf,
        free_bytes: impl Fn(&Path) -> Option<u64> + Send + Sync + 'static,
    ) -> Self {
        Self {
            ledger: Arc::new(Ledger {
                root,
                free_bytes: Box::new(free_bytes),
                state: Mutex::new(LedgerState::default()),
                changed: Notify::new(),
            }),
            wait: None,
        }
    }

    /// Sets the download wait bound and its time source for quotas issued by this ledger.
    #[must_use]
    pub fn with_scratch_wait(mut self, clock: impl Clock + 'static, timeout: Duration) -> Self {
        self.wait = Some((Arc::new(clock), timeout));
        self
    }

    /// Admits an attempt against unused and pending promises and store pending bytes.
    ///
    /// # Errors
    /// Returns the observed free bytes when the reservation cannot be admitted.
    pub fn try_admit(&self, bytes: u64) -> Result<AttemptReservation, u64> {
        let free = (self.ledger.free_bytes)(&self.ledger.root).unwrap_or(0);
        let mut state = self.ledger.state.lock();
        let Some(promised) = state.attempt_promised.checked_add(state.store_pending) else {
            return Err(free);
        };
        if bytes > free.saturating_sub(promised) {
            return Err(free);
        }
        let Some(total) = state.attempt_promised.checked_add(bytes) else {
            return Err(free);
        };
        if state.attempt_owned.checked_add(total).is_none() {
            return Err(free);
        }
        state.attempt_promised = total;
        Ok(AttemptReservation {
            attempt: Arc::new(Attempt {
                ledger: Arc::clone(&self.ledger),
                state: Mutex::new(State {
                    reserved: bytes,
                    grown: 0,
                    unused: bytes,
                    pending: 0,
                    owned: 0,
                    peak: 0,
                    closed: false,
                }),
            }),
        })
    }

    /// Returns a quota for shared-store allocations on this volume.
    #[must_use]
    pub fn store_quota(&self) -> StoreQuota {
        StoreQuota {
            scratch: self.clone(),
        }
    }

    /// Returns the current and peak shared-store accounting in bytes.
    #[must_use]
    pub fn store_usage(&self) -> StoreScratchUsage {
        let state = self.ledger.state.lock();
        StoreScratchUsage {
            promised: state.store_pending,
            owned: state.store_owned,
            peak: state.store_peak,
        }
    }

    /// Returns a coherent snapshot of live attempt and shared-store bytes.
    #[must_use]
    pub fn live_usage(&self) -> LiveScratchUsage {
        let state = self.ledger.state.lock();
        LiveScratchUsage {
            attempt_promised: state.attempt_promised,
            attempt_owned: state.attempt_owned,
            store_promised: state.store_pending,
            store_owned: state.store_owned,
        }
    }
}

/// Live scratch promises and allocations across all attempts and the shared store, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveScratchUsage {
    /// Attempt bytes promised but not yet allocated, including unused reservations.
    pub attempt_promised: u64,
    /// Attempt bytes currently allocated.
    pub attempt_owned: u64,
    /// Shared-store bytes promised but not yet allocated.
    pub store_promised: u64,
    /// Shared-store bytes currently allocated.
    pub store_owned: u64,
}

struct Attempt {
    ledger: Arc<Ledger>,
    state: Mutex<State>,
}

struct State {
    reserved: u64,
    grown: u64,
    unused: u64,
    pending: u64,
    owned: u64,
    peak: u64,
    closed: bool,
}

/// Owns an attempt reservation until admission ends.
pub struct AttemptReservation {
    attempt: Arc<Attempt>,
}

impl AttemptReservation {
    /// Returns a quota tied to this attempt.
    #[must_use]
    pub fn quota(&self) -> AttemptQuota {
        AttemptQuota {
            attempt: Arc::clone(&self.attempt),
        }
    }

    /// Returns the attempt accounting in bytes.
    #[must_use]
    pub fn usage(&self) -> ScratchUsage {
        let state = self.attempt.state.lock();
        ScratchUsage {
            reserved: state.reserved,
            grown: state.grown,
            promised: state.unused + state.pending,
            owned: state.owned,
            peak: state.peak,
        }
    }
}

impl Drop for AttemptReservation {
    fn drop(&mut self) {
        let mut state = self.attempt.state.lock();
        state.closed = true;
        self.attempt.ledger.state.lock().attempt_promised -= state.unused;
        state.unused = 0;
        self.attempt.ledger.changed.notify_waiters();
    }
}

/// Cloneable quota for allocations belonging to one attempt.
#[derive(Clone)]
pub struct AttemptQuota {
    attempt: Arc<Attempt>,
}

impl AttemptQuota {
    /// Reserves physical headroom for an attempt allocation, growing its promise if needed.
    ///
    /// # Errors
    /// Returns capacity when the attempt is closed or insufficient space remains.
    pub fn reserve(&self, bytes: u64) -> Result<ScratchCharge, Capacity> {
        let ledger = &self.attempt.ledger;
        let free = (ledger.free_bytes)(&ledger.root);
        let mut state = self.attempt.state.lock();
        let fail = || Capacity::Volume { requested: bytes };
        if state.closed {
            return Err(fail());
        }
        let pending = state.pending.checked_add(bytes).ok_or_else(fail)?;
        let used = pending.checked_add(state.owned).ok_or_else(fail)?;
        let growth = bytes.saturating_sub(state.unused);
        let grown = state.grown.checked_add(growth).ok_or_else(fail)?;
        let mut accounting = ledger.state.lock();
        let physical_pending = accounting
            .attempt_pending
            .checked_add(accounting.store_pending)
            .ok_or_else(fail)?;
        if let Some(free) = free {
            if bytes > free.saturating_sub(physical_pending) {
                return Err(if growth == 0 {
                    fail()
                } else {
                    Capacity::Reservation { required: used }
                });
            }
        } else if bytes != 0 {
            return Err(fail());
        }
        let attempt_promised = accounting
            .attempt_promised
            .checked_add(growth)
            .ok_or_else(fail)?;
        accounting
            .attempt_owned
            .checked_add(attempt_promised)
            .ok_or_else(fail)?;
        let attempt_pending = accounting
            .attempt_pending
            .checked_add(bytes)
            .ok_or_else(fail)?;
        accounting.attempt_promised = attempt_promised;
        accounting.attempt_pending = attempt_pending;
        state.grown = grown;
        state.unused = state.unused.saturating_sub(bytes);
        state.pending = pending;
        state.peak = state.peak.max(used);
        Ok(ScratchCharge {
            attempt: Arc::clone(&self.attempt),
            bytes,
            allocated: false,
        })
    }
}

impl vfs_store::Quota for AttemptQuota {
    type Charge = ScratchCharge;

    fn reserve(&self, bytes: u64) -> Result<Self::Charge, Capacity> {
        self.reserve(bytes)
    }
}

/// A charge held until its attempt allocation is released.
pub struct ScratchCharge {
    attempt: Arc<Attempt>,
    bytes: u64,
    allocated: bool,
}

impl QuotaCharge for ScratchCharge {
    fn mark_allocated(&mut self) {
        if self.allocated {
            return;
        }
        let mut state = self.attempt.state.lock();
        let mut accounting = self.attempt.ledger.state.lock();
        accounting.attempt_promised -= self.bytes;
        accounting.attempt_pending -= self.bytes;
        accounting.attempt_owned += self.bytes;
        state.pending -= self.bytes;
        state.owned += self.bytes;
        self.allocated = true;
    }
}

impl Drop for ScratchCharge {
    fn drop(&mut self) {
        let mut state = self.attempt.state.lock();
        if self.allocated {
            state.owned -= self.bytes;
            self.attempt.ledger.state.lock().attempt_owned -= self.bytes;
            self.attempt.ledger.changed.notify_waiters();
            return;
        }
        state.pending -= self.bytes;
        let mut accounting = self.attempt.ledger.state.lock();
        accounting.attempt_pending -= self.bytes;
        if state.closed {
            accounting.attempt_promised -= self.bytes;
        } else {
            state.unused += self.bytes;
        }
        self.attempt.ledger.changed.notify_waiters();
    }
}

/// Attempt reservation and allocation accounting, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScratchUsage {
    /// Initial reservation.
    pub reserved: u64,
    /// Additional promise acquired for allocations after admission.
    pub grown: u64,
    /// Bytes promised but not yet allocated.
    pub promised: u64,
    /// Bytes currently allocated.
    pub owned: u64,
    /// Peak pending plus owned bytes.
    pub peak: u64,
}

/// Cloneable quota for shared-store allocations independent of attempts.
#[derive(Clone)]
pub struct StoreQuota {
    scratch: ScratchLedger,
}

impl vfs_store::Quota for StoreQuota {
    type Charge = StoreCharge;

    fn reserve(&self, bytes: u64) -> Result<StoreCharge, Capacity> {
        let fail = || Capacity::Volume { requested: bytes };
        let ledger = &self.scratch.ledger;
        let free = (ledger.free_bytes)(&ledger.root).unwrap_or(0);
        let mut state = ledger.state.lock();
        let physical_pending = state
            .attempt_pending
            .checked_add(state.store_pending)
            .ok_or_else(fail)?;
        if bytes > free.saturating_sub(physical_pending) {
            return Err(fail());
        }
        let pending = state.store_pending.checked_add(bytes).ok_or_else(fail)?;
        let used = pending.checked_add(state.store_owned).ok_or_else(fail)?;
        physical_pending.checked_add(bytes).ok_or_else(fail)?;
        state.store_pending = pending;
        state.store_peak = state.store_peak.max(used);
        Ok(StoreCharge {
            ledger: Arc::clone(ledger),
            bytes,
            allocated: false,
        })
    }

    fn space_changed(&self) -> Option<&Notify> {
        self.scratch
            .wait
            .as_ref()
            .map(|_| &self.scratch.ledger.changed)
    }

    fn scratch_deadline(&self) -> BoxFuture<'_, ()> {
        self.scratch.wait.as_ref().map_or_else(
            || Box::pin(std::future::ready(())) as BoxFuture<'_, ()>,
            |(clock, timeout)| Box::pin(clock.sleep(*timeout)),
        )
    }
}

/// A shared-store charge released when its backing is released.
pub struct StoreCharge {
    ledger: Arc<Ledger>,
    bytes: u64,
    allocated: bool,
}

impl QuotaCharge for StoreCharge {
    fn mark_allocated(&mut self) {
        if self.allocated {
            return;
        }
        let mut state = self.ledger.state.lock();
        state.store_pending -= self.bytes;
        state.store_owned += self.bytes;
        self.allocated = true;
    }
}

impl Drop for StoreCharge {
    fn drop(&mut self) {
        let mut state = self.ledger.state.lock();
        if self.allocated {
            state.store_owned -= self.bytes;
        } else {
            state.store_pending -= self.bytes;
        }
        self.ledger.changed.notify_waiters();
    }
}

/// Shared-store reservation and allocation accounting, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreScratchUsage {
    /// Bytes promised but not yet allocated.
    pub promised: u64,
    /// Bytes currently allocated.
    pub owned: u64,
    /// Peak pending plus owned bytes.
    pub peak: u64,
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use vfs_store::{Capacity, Quota};

    use super::{LiveScratchUsage, QuotaCharge, ScratchLedger, ScratchUsage, StoreScratchUsage};

    fn ledger(free: u64) -> ScratchLedger {
        ScratchLedger::with_probe(PathBuf::new(), move |_| Some(free))
    }

    #[test]
    fn live_usage_tracks_attempts_and_store_through_late_drop() {
        let ledger = ledger(100);
        let attempt = ledger.try_admit(40).unwrap();
        let mut charge = attempt.quota().reserve(30).unwrap();
        let other = ledger.try_admit(10).unwrap();
        let mut store_owned = ledger.store_quota().reserve(7).unwrap();
        store_owned.mark_allocated();
        let store_pending = ledger.store_quota().reserve(5).unwrap();
        assert_eq!(
            ledger.live_usage(),
            LiveScratchUsage {
                attempt_promised: 50,
                attempt_owned: 0,
                store_promised: 5,
                store_owned: 7,
            }
        );
        charge.mark_allocated();
        charge.mark_allocated();
        assert_eq!(
            ledger.live_usage(),
            LiveScratchUsage {
                attempt_promised: 20,
                attempt_owned: 30,
                store_promised: 5,
                store_owned: 7,
            }
        );
        drop(attempt);
        assert_eq!(
            ledger.live_usage(),
            LiveScratchUsage {
                attempt_promised: 10,
                attempt_owned: 30,
                store_promised: 5,
                store_owned: 7,
            }
        );
        drop(charge);
        assert_eq!(
            ledger.live_usage(),
            LiveScratchUsage {
                attempt_promised: 10,
                attempt_owned: 0,
                store_promised: 5,
                store_owned: 7,
            }
        );
        drop((other, store_pending, store_owned));
        assert_eq!(
            ledger.live_usage(),
            LiveScratchUsage {
                attempt_promised: 0,
                attempt_owned: 0,
                store_promised: 0,
                store_owned: 0,
            }
        );
    }

    #[test]
    fn aggregate_attempt_accounting_rejects_overflow() {
        let ledger = ledger(u64::MAX);
        let attempt = ledger.try_admit(u64::MAX).unwrap();
        let mut charge = attempt.quota().reserve(u64::MAX).unwrap();
        charge.mark_allocated();
        assert!(ledger.try_admit(1).is_err());
        assert!(attempt.quota().reserve(1).is_err());
        drop(charge);
        assert!(ledger.try_admit(1).is_ok());
    }

    #[test]
    fn unused_admission_promises_do_not_block_physical_allocations() {
        const GIB: u64 = 1 << 30;
        let ledger = ledger(100 * GIB);
        let attempt = ledger.try_admit(96 * GIB).unwrap();
        assert!(ledger.try_admit(6 * GIB).is_err());

        let store = ledger.store_quota().reserve(6 * GIB).unwrap();
        let existing = attempt.quota().reserve(96 * GIB - 6 * GIB).unwrap();
        assert!(attempt.quota().reserve(5 * GIB).is_err());
        drop(existing);
        drop(store);
        let growth = attempt.quota().reserve(97 * GIB).unwrap();
        assert!(ledger.store_quota().reserve(4 * GIB).is_err());
        drop(growth);
        assert!(attempt.quota().reserve(6 * GIB).is_ok());
    }

    #[test]
    fn store_promises_share_headroom_and_release_once() {
        let available = Arc::new(AtomicU64::new(100));
        let probe = Arc::clone(&available);
        let ledger =
            ScratchLedger::with_probe(PathBuf::new(), move |_| Some(probe.load(Ordering::SeqCst)));
        let quota = ledger.store_quota();
        let pending = quota.reserve(30).unwrap();
        assert!(ledger.try_admit(71).is_err());
        let attempt = ledger.try_admit(70).unwrap();
        assert!(quota.reserve(1).is_ok());
        drop(attempt);
        drop(pending);
        assert_eq!(ledger.store_usage().promised, 0);

        let mut allocated = quota.reserve(40).unwrap();
        available.store(60, Ordering::SeqCst);
        allocated.mark_allocated();
        allocated.mark_allocated();
        assert_eq!(
            ledger.store_usage(),
            StoreScratchUsage {
                promised: 0,
                owned: 40,
                peak: 40
            }
        );
        assert!(ledger.try_admit(60).is_ok());
        drop(allocated);
        assert_eq!(
            ledger.store_usage(),
            StoreScratchUsage {
                promised: 0,
                owned: 0,
                peak: 40
            }
        );
        assert!(quota.reserve(60).is_ok());
    }

    #[test]
    fn already_allocated_bytes_do_not_count_against_second_attempt() {
        const BLOCK: u64 = 4096;
        let available = Arc::new(AtomicU64::new(BLOCK * 2));
        let probe = Arc::clone(&available);
        let ledger =
            ScratchLedger::with_probe(PathBuf::new(), move |_| Some(probe.load(Ordering::SeqCst)));
        let first = ledger.try_admit(0).unwrap();
        let mut allocated = first.quota().reserve(BLOCK).unwrap();
        available.store(BLOCK, Ordering::SeqCst);
        allocated.mark_allocated();
        assert_eq!(first.usage().promised, 0);
        assert_eq!(first.usage().owned, BLOCK);
        let second = ledger.try_admit(0).unwrap();
        assert!(second.quota().reserve(BLOCK).is_ok());
        drop(allocated);
        assert_eq!(first.usage().owned, 0);
    }

    #[test]
    fn external_allocation_blocks_reserved_scratch_without_leaking_a_promise() {
        let available = Arc::new(AtomicU64::new(100));
        let probe = Arc::clone(&available);
        let ledger =
            ScratchLedger::with_probe(PathBuf::new(), move |_| Some(probe.load(Ordering::SeqCst)));
        let first = ledger.try_admit(0).unwrap();
        let promised = first.quota().reserve(50).unwrap();
        let second = ledger.try_admit(20).unwrap();
        available.store(60, Ordering::SeqCst);
        assert!(matches!(
            second.quota().reserve(20),
            Err(Capacity::Volume { requested: 20 })
        ));
        assert_eq!(second.usage().promised, 20);
        drop((promised, first));
        assert!(second.quota().reserve(60).is_ok());
    }

    #[test]
    fn denied_growth_reports_total_attempt_scratch_needed() {
        let ledger = ledger(100);
        let attempt = ledger.try_admit(40).unwrap();
        let quota = attempt.quota();
        let existing = quota.reserve(30).unwrap();
        assert!(matches!(
            quota.reserve(80),
            Err(Capacity::Reservation { required: 110 })
        ));
        assert_eq!(attempt.usage().promised, 40);
        drop(existing);
    }

    #[test]
    fn grows_only_for_deficit_and_keeps_grant_until_attempt_ends() {
        let ledger = ledger(127);
        let attempt = ledger.try_admit(40).unwrap();
        let quota = attempt.quota();
        let first = quota.reserve(30).unwrap();
        let second = quota.reserve(50).unwrap();
        assert_eq!(
            attempt.usage(),
            ScratchUsage {
                reserved: 40,
                grown: 40,
                promised: 80,
                owned: 0,
                peak: 80
            }
        );
        drop(first);
        let third = quota.reserve(30).unwrap();
        assert_eq!(attempt.usage().grown, 40);
        assert!(ledger.try_admit(48).is_err());
        drop((second, third));
        assert!(ledger.try_admit(48).is_err());
        drop(attempt);
        assert!(ledger.try_admit(127).is_ok());
    }

    #[test]
    fn charges_outlive_reservation_and_closed_quota_cannot_charge() {
        let ledger = ledger(100);
        let attempt = ledger.try_admit(60).unwrap();
        let quota = attempt.quota();
        let first = quota.reserve(30).unwrap();
        let second = quota.reserve(20).unwrap();
        drop(attempt);
        assert!(quota.reserve(1).is_err());
        assert!(ledger.try_admit(51).is_err());
        drop(first);
        let other = ledger.try_admit(80).unwrap();
        drop(second);
        assert!(ledger.try_admit(20).is_ok());
        drop(other);
    }

    #[test]
    fn concurrent_growth_cannot_oversubscribe() {
        let ledger = ledger(100);
        let a = ledger.try_admit(10).unwrap();
        let b = ledger.try_admit(10).unwrap();
        let barrier = Arc::new(Barrier::new(3));
        thread::scope(|scope| {
            let handles: Vec<_> = [a.quota(), b.quota()]
                .into_iter()
                .map(|quota| {
                    let barrier = Arc::clone(&barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        quota.reserve(60)
                    })
                })
                .collect();
            barrier.wait();
            let results: Vec<_> = handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect();
            assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        });
    }

    #[test]
    fn unavailable_probe_allows_zero_only() {
        let ledger = ScratchLedger::with_probe(PathBuf::new(), |_| None);
        assert!(ledger.try_admit(1).is_err());
        let attempt = ledger.try_admit(0).unwrap();
        assert!(attempt.quota().reserve(1).is_err());
    }
}
