use std::collections::HashMap;
use std::hash::Hash;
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
/// staging data. Calling [`PurgeFence::advance`] increments the store's monotonic purge
/// generation and poisons every active guard for that key without affecting unrelated keys or
/// retaining unbounded tombstones after active operations complete.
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

    /// Enters a fenced operation for `key` at the current purge generation for `key`.
    pub(crate) fn enter(self: &Arc<Self>, key: Key) -> PurgeGuard<Key> {
        let mut state = self.state.lock();
        let current_generation = state.generation;
        let observed = if let Some(entry) = state.active.get_mut(&key) {
            entry.active += 1;
            entry.purged_generation
        } else {
            state.active.insert(
                key,
                ActiveKey {
                    active: 1,
                    purged_generation: current_generation,
                },
            );
            current_generation
        };
        drop(state);
        PurgeGuard {
            fence: Arc::clone(self),
            key,
            start_generation: observed,
        }
    }

    /// Advances the partition's monotonic purge generation and fences all active guards for `key`.
    pub(crate) fn advance(&self, key: Key) -> u64 {
        let mut state = self.state.lock();
        let next = state.generation.saturating_add(1);
        state.generation = next;
        self.generation.store(next, Ordering::Release);
        if let Some(entry) = state.active.get_mut(&key) {
            entry.purged_generation = next;
        }
        next
    }
}

/// Guard tying one in-flight store operation to the purge generation observed when it started.
#[derive(Debug)]
pub(crate) struct PurgeGuard<Key: Copy + Eq + Hash> {
    fence: Arc<PurgeFence<Key>>,
    key: Key,
    start_generation: u64,
}

impl<Key: Copy + Eq + Hash> PurgeGuard<Key> {
    /// Returns `true` if `self.key` was purged after this guard was created.
    pub(crate) fn is_purged(&self) -> bool {
        let state = self.fence.state.lock();
        state
            .active
            .get(&self.key)
            .is_some_and(|entry| entry.purged_generation != self.start_generation)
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
    use super::PurgeFence;

    #[test]
    fn fences_only_pre_purge_guards_for_matching_key_and_cleans_up() {
        let fence = PurgeFence::<u32>::new();
        assert_eq!(fence.generation(), 0);

        let before = fence.enter(1);
        let unrelated = fence.enter(2);
        assert!(!before.is_purged());
        assert!(!unrelated.is_purged());

        assert_eq!(fence.advance(1), 1);
        assert_eq!(fence.generation(), 1);
        assert!(before.is_purged());
        assert!(!unrelated.is_purged());

        let after_first = fence.enter(1);
        assert!(!after_first.is_purged());

        assert_eq!(fence.advance(1), 2);
        assert_eq!(fence.generation(), 2);
        assert!(before.is_purged());
        assert!(after_first.is_purged());
        assert!(!unrelated.is_purged());

        let after_second = fence.enter(1);
        assert!(!after_second.is_purged());

        drop(before);
        drop(after_first);
        drop(after_second);
        drop(unrelated);
        assert!(fence.state.lock().active.is_empty());
    }
}
