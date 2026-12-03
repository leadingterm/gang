use std::collections::HashMap;
use std::hash::Hash;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

#[derive(Debug)]
struct ActiveKey {
    /// Live [`PurgeGuard`] count for this key.
    active: usize,
    /// Latest purge generation recorded for this key while `active > 0`.
    purged_generation: u64,
}

#[derive(Debug)]
struct FenceState<Key: Copy + Eq + Hash> {
    /// Strictly monotonic purge generation for this partition.
    generation: u64,
    /// Active keys currently executing an operation that must be fenced against purges.
    /// Entries are removed as soon as their last [`PurgeGuard`] drops.
    active: HashMap<Key, ActiveKey>,
}

/// Monotonic purge-generation fence scoped to one store partition.
///
/// Each in-flight fetch, upload, or publication acquires a [`PurgeGuard`] before reading or
/// staging data. Calling [`PurgeFence::advance`] increments the partition's monotonic purge
/// generation and poisons every active guard for that key without affecting unrelated keys or
/// retaining unbounded tombstones after active operations complete.
///
/// Checking [`PurgeGuard::purged_generation`] compares the atomic partition generation first,
/// avoiding mutex acquisition on the unpurged hot path.
#[derive(Debug)]
pub(crate) struct PurgeFence<Key: Copy + Eq + Hash> {
    state: Mutex<FenceState<Key>>,
    generation: AtomicU64,
}

impl<Key: Copy + Eq + Hash> PurgeFence<Key> {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(FenceState {
                generation: 0,
                active: HashMap::new(),
            }),
            generation: AtomicU64::new(0),
        })
    }

    /// Returns the current monotonic purge generation of this partition.
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Enters a fenced operation for `key` at the current partition purge generation.
    pub(crate) fn enter(self: &Arc<Self>, key: Key) -> PurgeGuard<Key> {
        let mut state = self.state.lock();
        let current_generation = state.generation;
        if let Some(entry) = state.active.get_mut(&key) {
            entry.active += 1;
        } else {
            state.active.insert(
                key,
                ActiveKey {
                    active: 1,
                    purged_generation: current_generation,
                },
            );
        }
        drop(state);
        PurgeGuard {
            fence: Arc::clone(self),
            key,
            start_generation: current_generation,
        }
    }

    /// Advances the partition's monotonic purge generation and fences all active guards for `key`.
    ///
    /// Fails closed if the monotonic `u64` generation counter is exhausted.
    pub(crate) fn advance(&self, key: Key) -> io::Result<u64> {
        let mut state = self.state.lock();
        let Some(next) = state.generation.checked_add(1) else {
            return Err(io::Error::other("purge generation exhausted"));
        };
        state.generation = next;
        self.generation.store(next, Ordering::Release);
        if let Some(entry) = state.active.get_mut(&key) {
            entry.purged_generation = next;
        }
        Ok(next)
    }
}

/// Guard tying one in-flight store operation to the purge generation observed when it started.
#[derive(Debug)]
pub(crate) struct PurgeGuard<Key: Copy + Eq + Hash> {
    fence: Arc<PurgeFence<Key>>,
    key: Key,
    start_generation: u64,
}

impl<Key: Copy + Eq + Hash> Clone for PurgeGuard<Key> {
    fn clone(&self) -> Self {
        if let Some(entry) = self.fence.state.lock().active.get_mut(&self.key) {
            entry.active += 1;
        }
        Self {
            fence: Arc::clone(&self.fence),
            key: self.key,
            start_generation: self.start_generation,
        }
    }
}

impl<Key: Copy + Eq + Hash> PurgeGuard<Key> {
    /// Returns the purge generation if `self.key` was purged after this guard was created.
    ///
    /// Takes no lock on the common path where no purge has occurred since entry.
    pub(crate) fn purged_generation(&self) -> Option<u64> {
        if self.fence.generation.load(Ordering::Acquire) == self.start_generation {
            return None;
        }
        let state = self.fence.state.lock();
        state
            .active
            .get(&self.key)
            .filter(|entry| entry.purged_generation > self.start_generation)
            .map(|entry| entry.purged_generation)
    }
}

impl<Key: Copy + Eq + Hash> Drop for PurgeGuard<Key> {
    fn drop(&mut self) {
        let mut state = self.fence.state.lock();
        if let Some(entry) = state.active.get_mut(&self.key) {
            entry.active = entry.active.saturating_sub(1);
            if entry.active == 0 {
                state.active.remove(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::PurgeFence;

    #[test]
    fn fences_only_pre_purge_guards_for_matching_key_and_cleans_up() {
        let fence = PurgeFence::<u32>::new();
        assert_eq!(fence.generation(), 0);

        let before = fence.enter(1);
        let unrelated = fence.enter(2);
        assert_eq!(before.purged_generation(), None);
        assert_eq!(unrelated.purged_generation(), None);

        assert_eq!(fence.advance(1).unwrap(), 1);
        assert_eq!(fence.generation(), 1);
        assert_eq!(before.purged_generation(), Some(1));
        assert_eq!(unrelated.purged_generation(), None);

        let after_first = fence.enter(1);
        assert_eq!(after_first.purged_generation(), None);

        // Purging an unrelated key must not fence `after_first` or `unrelated`.
        assert_eq!(fence.advance(3).unwrap(), 2);
        assert_eq!(after_first.purged_generation(), None);
        assert_eq!(unrelated.purged_generation(), None);
        assert_eq!(before.purged_generation(), Some(1));

        assert_eq!(fence.advance(1).unwrap(), 3);
        assert_eq!(fence.generation(), 3);
        assert_eq!(before.purged_generation(), Some(3));
        assert_eq!(after_first.purged_generation(), Some(3));
        assert_eq!(unrelated.purged_generation(), None);

        let after_second = fence.enter(1);
        assert_eq!(after_second.purged_generation(), None);

        drop(before);
        drop(after_first);
        drop(after_second);
        drop(unrelated);
        assert!(fence.state.lock().active.is_empty());
    }

    #[test]
    fn fails_closed_when_generation_counter_is_exhausted() {
        let fence = PurgeFence::<u32>::new();
        {
            let mut state = fence.state.lock();
            state.generation = u64::MAX;
            fence.generation.store(u64::MAX, Ordering::Release);
        }
        assert!(fence.advance(1).is_err());
        assert_eq!(fence.generation(), u64::MAX);
    }
}
