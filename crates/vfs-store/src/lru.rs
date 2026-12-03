//! Sharded O(1) intrusive-slab LRU index with lease and tree pinning.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use tokio::sync::Notify;

/// Number of independent LRU shards, keyed by the first nibble of the key shard byte.
pub const SHARD_COUNT: usize = 16;

/// A key that supplies the byte used to choose an LRU shard.
///
/// Equal keys must always return the same shard byte.
pub trait IndexKey: Copy + Eq + Hash {
    /// Returns the byte whose first nibble selects the shard.
    fn shard_byte(&self) -> u8;
}

/// The category of a pin on an indexed entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PinKind {
    /// Pinned by a lease.
    Lease,
    /// Pinned by a tree.
    Tree,
}

/// An entry removed by [`ShardedLru::evict_unpinned_until`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvictedEntry<Key: IndexKey> {
    /// Key of the evicted entry.
    pub key: Key,
    /// Logical byte size of the evicted blob.
    pub size: u64,
}

/// Outcome of inserting a key into [`ShardedLru`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertOutcome {
    /// The entry was newly inserted and added `size` bytes to the cache.
    Inserted {
        /// Byte size added to the cache.
        size: u64,
    },
    /// The entry was already resident; its recency was refreshed without changing `size_bytes`.
    AlreadyPresent,
}

#[derive(Debug)]
struct Node<Key: IndexKey> {
    key: Key,
    size: u64,
    generation: u64,
    stamp: u64,
    verified: bool,
    charge: Option<Weak<SharedCharge>>,
    lease_pins: u32,
    tree_pins: u32,
    prev: Option<usize>,
    next: Option<usize>,
    in_unpinned_list: bool,
}

impl<Key: IndexKey> Node<Key> {
    const fn is_pinned(&self) -> bool {
        self.lease_pins > 0 || self.tree_pins > 0
    }
}

/// A lease pin bound to one residency, including after removal.
#[derive(Debug)]
pub struct ResidencyPin<Key: IndexKey> {
    lru: Arc<ShardedLru<Key>>,
    key: Key,
    generation: u64,
    _charge: Option<Arc<SharedCharge>>,
}

pub(crate) struct SharedCharge {
    _held: Box<dyn Send + Sync>,
}

impl SharedCharge {
    pub(crate) fn new(charge: impl Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            _held: Box::new(charge),
        })
    }
}

impl std::fmt::Debug for SharedCharge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedCharge").finish_non_exhaustive()
    }
}

impl<Key: IndexKey> ResidencyPin<Key> {
    /// Returns the key observed when this residency was pinned.
    pub const fn key(&self) -> Key {
        self.key
    }

    /// Refreshes recency only while the observed residency still exists.
    pub fn touch(&self) -> bool {
        self.lru.touch_inner(self.key, Some(self.generation))
    }

    /// Removes a vanished file's residency without affecting a replacement.
    pub fn remove_missing(&self) -> Option<u64> {
        self.lru.remove_if_generation(self.key, self.generation)
    }

    pub(crate) fn remove_with<E>(
        &self,
        before_remove: impl FnOnce() -> Result<(), E>,
    ) -> Result<Option<u64>, E> {
        self.lru
            .remove_inner_with(self.key, Some(self.generation), before_remove)
    }

    pub(crate) fn verified(&self) -> bool {
        self.lru
            .with_residency(self.key, self.generation, |node| node.verified)
            == Some(true)
    }

    pub(crate) fn mark_verified(&self) -> bool {
        self.lru
            .with_residency(self.key, self.generation, |node| node.verified = true)
            .is_some()
    }
}

impl<Key: IndexKey> Drop for ResidencyPin<Key> {
    fn drop(&mut self) {
        self.lru
            .unpin_inner(self.key, PinKind::Lease, Some(self.generation));
    }
}

#[derive(Debug)]
enum Slot<Key: IndexKey> {
    Occupied(Node<Key>),
    Vacant { next_free: Option<usize> },
}

#[derive(Debug)]
struct LruShard<Key: IndexKey> {
    index: HashMap<Key, usize>,
    slots: Vec<Slot<Key>>,
    free_head: Option<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl<Key: IndexKey> Default for LruShard<Key> {
    fn default() -> Self {
        Self {
            index: HashMap::new(),
            slots: Vec::new(),
            free_head: None,
            head: None,
            tail: None,
        }
    }
}

impl<Key: IndexKey> LruShard<Key> {
    fn contains(&self, key: Key) -> bool {
        self.index.contains_key(&key)
    }

    fn alloc_slot(&mut self, node: Node<Key>) -> usize {
        if let Some(idx) = self.free_head {
            let next_free = match self.slots.get(idx) {
                Some(Slot::Vacant { next_free }) => *next_free,
                _ => None,
            };
            self.free_head = next_free;
            if let Some(slot) = self.slots.get_mut(idx) {
                *slot = Slot::Occupied(node);
            }
            return idx;
        }
        let idx = self.slots.len();
        self.slots.push(Slot::Occupied(node));
        idx
    }

    fn free_slot(&mut self, idx: usize) {
        if let Some(slot) = self.slots.get_mut(idx) {
            *slot = Slot::Vacant {
                next_free: self.free_head,
            };
            self.free_head = Some(idx);
        }
    }

    fn node(&self, idx: usize) -> Option<&Node<Key>> {
        match self.slots.get(idx) {
            Some(Slot::Occupied(node)) => Some(node),
            _ => None,
        }
    }

    fn node_mut(&mut self, idx: usize) -> Option<&mut Node<Key>> {
        match self.slots.get_mut(idx) {
            Some(Slot::Occupied(node)) => Some(node),
            _ => None,
        }
    }

    fn unlink(&mut self, idx: usize) {
        let Some((prev, next, in_list)) = self
            .node(idx)
            .map(|node| (node.prev, node.next, node.in_unpinned_list))
        else {
            return;
        };
        if !in_list {
            return;
        }
        if let Some(prev_idx) = prev {
            if let Some(prev_node) = self.node_mut(prev_idx) {
                prev_node.next = next;
            }
        } else {
            self.head = next;
        }
        if let Some(next_idx) = next {
            if let Some(next_node) = self.node_mut(next_idx) {
                next_node.prev = prev;
            }
        } else {
            self.tail = prev;
        }
        if let Some(node) = self.node_mut(idx) {
            node.prev = None;
            node.next = None;
            node.in_unpinned_list = false;
        }
    }

    fn link_front(&mut self, idx: usize) {
        let old_head = self.head;
        if let Some(node) = self.node_mut(idx) {
            if node.in_unpinned_list {
                return;
            }
            node.prev = None;
            node.next = old_head;
            node.in_unpinned_list = true;
        } else {
            return;
        }
        if let Some(head_idx) = old_head
            && let Some(head_node) = self.node_mut(head_idx)
        {
            head_node.prev = Some(idx);
        }
        self.head = Some(idx);
        if self.tail.is_none() {
            self.tail = Some(idx);
        }
    }

    fn move_to_front(&mut self, idx: usize) {
        let is_already_head = self.head == Some(idx);
        let in_list = self.node(idx).is_some_and(|node| node.in_unpinned_list);
        if !in_list || is_already_head {
            return;
        }
        self.unlink(idx);
        self.link_front(idx);
    }

    fn oldest_unpinned_stamp(&self) -> Option<u64> {
        self.tail
            .and_then(|idx| self.node(idx))
            .map(|node| node.stamp)
    }

    fn pop_unpinned_tail(&mut self) -> Option<(Key, u64)> {
        let idx = self.tail?;
        let (key, size) = self.node(idx).map(|node| (node.key, node.size))?;
        self.unlink(idx);
        self.index.remove(&key);
        self.free_slot(idx);
        Some((key, size))
    }

    fn rebuild_unpinned_by_stamp(&mut self) {
        let mut entries: Vec<(u64, usize)> = self
            .index
            .values()
            .copied()
            .filter_map(|idx| {
                let node = self.node(idx)?;
                if node.is_pinned() {
                    None
                } else {
                    Some((node.stamp, idx))
                }
            })
            .collect();
        entries.sort_unstable_by_key(|entry| std::cmp::Reverse(entry.0));

        self.head = None;
        self.tail = None;
        for slot in &mut self.slots {
            if let Slot::Occupied(node) = slot {
                node.prev = None;
                node.next = None;
                node.in_unpinned_list = false;
            }
        }
        let mut prev: Option<usize> = None;
        for (_, idx) in entries {
            if let Some(node) = self.node_mut(idx) {
                node.prev = prev;
                node.next = None;
                node.in_unpinned_list = true;
            }
            if let Some(prev_idx) = prev {
                if let Some(prev_node) = self.node_mut(prev_idx) {
                    prev_node.next = Some(idx);
                }
            } else {
                self.head = Some(idx);
            }
            prev = Some(idx);
        }
        self.tail = prev;
    }
}

/// Sixteen-way sharded O(1) LRU index.
///
/// Each shard protects an intrusive doubly linked list over an index-backed slab. Publication
/// and eviction callbacks run under the shard lock. Pinned entries are unlinked from the
/// evictable chain on `0 -> 1` pin transitions and re-inserted at the MRU head when their total
/// pin count returns to zero, keeping eviction O(1).
#[derive(Debug)]
pub struct ShardedLru<Key: IndexKey> {
    shards: [Mutex<LruShard<Key>>; SHARD_COUNT],
    stamp_clock: AtomicU64,
    generation_clock: AtomicU64,
    size_bytes: AtomicU64,
    pinned_bytes: AtomicU64,
    pinned_objects: AtomicU64,
    tree_pinned_bytes: AtomicU64,
    evictions: AtomicU64,
    evicted_bytes: AtomicU64,
    entry_count: AtomicU64,
    evictable: Notify,
}

impl<Key: IndexKey> Default for ShardedLru<Key> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Key: IndexKey> ShardedLru<Key> {
    /// Creates an empty 16-shard [`ShardedLru`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(LruShard::default())),
            stamp_clock: AtomicU64::new(1),
            generation_clock: AtomicU64::new(1),
            size_bytes: AtomicU64::new(0),
            pinned_bytes: AtomicU64::new(0),
            pinned_objects: AtomicU64::new(0),
            tree_pinned_bytes: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            evicted_bytes: AtomicU64::new(0),
            entry_count: AtomicU64::new(0),
            evictable: Notify::new(),
        }
    }

    /// Maps a key to its shard index (`0..16`) using the first nibble of its shard byte.
    #[must_use]
    pub fn shard_index(key: &Key) -> usize {
        usize::from(key.shard_byte() >> 4)
    }

    fn next_stamp(&self) -> u64 {
        self.stamp_clock.fetch_add(1, Ordering::Relaxed)
    }

    /// Returns `true` if `key` is currently indexed.
    #[must_use]
    pub fn contains(&self, key: Key) -> bool {
        let shard = self.shards[Self::shard_index(&key)].lock();
        shard.contains(key)
    }

    /// Inserts `key` of `size` bytes as an unpinned MRU entry, or touches it if already present.
    pub fn insert(&self, key: Key, size: u64) -> InsertOutcome {
        self.insert_inner(key, size, None, None)
    }

    /// Atomically inserts `key` of `size` bytes and acquires a pin of `kind`.
    ///
    /// If `key` is already present, its recency is updated and the pin count is incremented
    /// atomically under the shard lock so concurrent eviction cannot reclaim the entry first.
    pub fn insert_pinned(&self, key: Key, size: u64, kind: PinKind) -> InsertOutcome {
        self.insert_inner(key, size, None, Some(kind))
    }

    /// Inserts `key` with an explicit startup `stamp`, advancing the internal stamp clock past it.
    pub fn insert_with_stamp(&self, key: Key, size: u64, stamp: u64) -> InsertOutcome {
        self.stamp_clock
            .fetch_max(stamp.saturating_add(1), Ordering::Relaxed);
        self.insert_inner(key, size, Some(stamp), None)
    }

    /// Sorts each shard's unpinned LRU chain by `stamp` so startup-scanned `atime`/`ctime` order
    /// governs subsequent evictions.
    pub fn rebuild_startup_order(&self) {
        for shard_lock in &self.shards {
            shard_lock.lock().rebuild_unpinned_by_stamp();
        }
    }

    fn insert_inner(
        &self,
        key: Key,
        size: u64,
        explicit_stamp: Option<u64>,
        initial_pin: Option<PinKind>,
    ) -> InsertOutcome {
        let mut shard = self.shards[Self::shard_index(&key)].lock();
        self.insert_in_shard(&mut shard, key, size, explicit_stamp, initial_pin)
            .0
    }

    /// Runs `publish` under the shard lock and indexes the entry on success.
    ///
    /// # Errors
    ///
    /// Returns the publication error without indexing the new entry.
    pub fn publish<E>(
        &self,
        key: Key,
        size: u64,
        publish: impl FnOnce() -> Result<(), E>,
    ) -> Result<InsertOutcome, E> {
        let mut shard = self.shards[Self::shard_index(&key)].lock();
        publish()?;
        Ok(self.insert_in_shard(&mut shard, key, size, None, None).0)
    }

    /// Publishes a missing key and pins the residency under the same shard lock.
    /// If the key already exists, pins it without calling `publish`.
    ///
    /// # Errors
    ///
    /// Returns the publication error without indexing or pinning the new entry.
    pub fn publish_pinned<E>(
        self: &Arc<Self>,
        key: Key,
        size: u64,
        publish: impl FnOnce() -> Result<(), E>,
    ) -> Result<(InsertOutcome, ResidencyPin<Key>), E> {
        self.publish_charged(key, size, None, publish)
    }

    pub(crate) fn publish_charged<E>(
        self: &Arc<Self>,
        key: Key,
        size: u64,
        charge: Option<Arc<SharedCharge>>,
        publish: impl FnOnce() -> Result<(), E>,
    ) -> Result<(InsertOutcome, ResidencyPin<Key>), E> {
        let mut shard = self.shards[Self::shard_index(&key)].lock();
        if !shard.index.contains_key(&key) {
            publish()?;
        }
        let (outcome, generation) =
            self.insert_in_shard(&mut shard, key, size, None, Some(PinKind::Lease));
        let held = if matches!(outcome, InsertOutcome::Inserted { .. }) {
            if let Some(node) = shard
                .index
                .get(&key)
                .copied()
                .and_then(|idx| shard.node_mut(idx))
            {
                node.charge = charge.as_ref().map(Arc::downgrade);
                node.verified = charge.is_some();
            }
            charge
        } else {
            shard
                .index
                .get(&key)
                .and_then(|idx| shard.node(*idx))
                .and_then(|node| node.charge.as_ref())
                .and_then(Weak::upgrade)
        };
        Ok((
            outcome,
            ResidencyPin {
                lru: Arc::clone(self),
                key,
                generation,
                _charge: held,
            },
        ))
    }

    fn insert_in_shard(
        &self,
        shard: &mut LruShard<Key>,
        key: Key,
        size: u64,
        explicit_stamp: Option<u64>,
        initial_pin: Option<PinKind>,
    ) -> (InsertOutcome, u64) {
        let stamp = explicit_stamp.unwrap_or_else(|| self.next_stamp());
        if let Some(&idx) = shard.index.get(&key)
            && let Some(node) = shard.node_mut(idx)
        {
            let entry_size = node.size;
            let generation = node.generation;
            let was_pinned = node.is_pinned();
            let was_tree_pinned = node.tree_pins > 0;
            node.stamp = stamp;
            match initial_pin {
                Some(PinKind::Lease) => {
                    node.lease_pins = node.lease_pins.saturating_add(1);
                }
                Some(PinKind::Tree) => {
                    node.tree_pins = node.tree_pins.saturating_add(1);
                }
                None => {}
            }
            let now_pinned = node.is_pinned();
            let now_tree_pinned = node.tree_pins > 0;
            if now_pinned && !was_pinned {
                shard.unlink(idx);
                self.pinned_bytes.fetch_add(entry_size, Ordering::Relaxed);
                self.pinned_objects.fetch_add(1, Ordering::Relaxed);
            } else if !now_pinned {
                shard.move_to_front(idx);
            }
            if now_tree_pinned && !was_tree_pinned {
                self.tree_pinned_bytes
                    .fetch_add(entry_size, Ordering::Relaxed);
            }
            return (InsertOutcome::AlreadyPresent, generation);
        }

        let (lease_pins, tree_pins) = match initial_pin {
            Some(PinKind::Lease) => (1, 0),
            Some(PinKind::Tree) => (0, 1),
            None => (0, 0),
        };
        let node = Node {
            key,
            size,
            generation: self.generation_clock.fetch_add(1, Ordering::Relaxed),
            stamp,
            verified: explicit_stamp.is_none(),
            charge: None,
            lease_pins,
            tree_pins,
            prev: None,
            next: None,
            in_unpinned_list: false,
        };
        let generation = node.generation;
        let pinned = node.is_pinned();
        let idx = shard.alloc_slot(node);
        shard.index.insert(key, idx);
        if !pinned {
            shard.link_front(idx);
        }
        self.size_bytes.fetch_add(size, Ordering::Release);
        self.entry_count.fetch_add(1, Ordering::Relaxed);
        if pinned {
            self.pinned_bytes.fetch_add(size, Ordering::Relaxed);
            self.pinned_objects.fetch_add(1, Ordering::Relaxed);
            if tree_pins > 0 {
                self.tree_pinned_bytes.fetch_add(size, Ordering::Relaxed);
            }
        }
        (InsertOutcome::Inserted { size }, generation)
    }

    /// Marks `key` as most recently used, returning `false` if `key` is not in the index.
    pub fn touch(&self, key: Key) -> bool {
        self.touch_inner(key, None)
    }

    fn touch_inner(&self, key: Key, generation: Option<u64>) -> bool {
        let stamp = self.next_stamp();
        let mut shard = self.shards[Self::shard_index(&key)].lock();
        let Some(&idx) = shard.index.get(&key) else {
            return false;
        };
        let Some(node) = shard.node_mut(idx) else {
            return false;
        };
        if generation.is_some_and(|expected| node.generation != expected) {
            return false;
        }
        node.stamp = stamp;
        if !node.is_pinned() {
            shard.move_to_front(idx);
        }
        true
    }

    /// Acquires a pin of `kind` on `key`, returning `false` if `key` is absent.
    pub fn pin(&self, key: Key, kind: PinKind) -> bool {
        self.pin_generation(key, kind).is_some()
    }

    /// Atomically observes a residency and acquires its generation-bound lease pin.
    pub fn pin_resident(self: &Arc<Self>, key: Key) -> Option<ResidencyPin<Key>> {
        let (generation, charge) = self.pin_with_charge(key, PinKind::Lease)?;
        Some(ResidencyPin {
            lru: Arc::clone(self),
            key,
            generation,
            _charge: charge,
        })
    }

    fn with_residency<Value>(
        &self,
        key: Key,
        generation: u64,
        update: impl FnOnce(&mut Node<Key>) -> Value,
    ) -> Option<Value> {
        let mut shard = self.shards[Self::shard_index(&key)].lock();
        let &index = shard.index.get(&key)?;
        let node = shard.node_mut(index)?;
        (node.generation == generation).then(|| update(node))
    }

    /// Acquires a pin and returns its residency generation, or `None` if absent.
    pub fn pin_generation(&self, key: Key, kind: PinKind) -> Option<u64> {
        self.pin_with_charge(key, kind)
            .map(|(generation, _)| generation)
    }

    fn pin_with_charge(&self, key: Key, kind: PinKind) -> Option<(u64, Option<Arc<SharedCharge>>)> {
        let mut shard = self.shards[Self::shard_index(&key)].lock();
        let &idx = shard.index.get(&key)?;
        let node = shard.node_mut(idx)?;
        let size = node.size;
        let generation = node.generation;
        let charge = node.charge.as_ref().and_then(Weak::upgrade);
        let was_pinned = node.is_pinned();
        let was_tree_pinned = node.tree_pins > 0;
        match kind {
            PinKind::Lease => node.lease_pins = node.lease_pins.saturating_add(1),
            PinKind::Tree => node.tree_pins = node.tree_pins.saturating_add(1),
        }
        let now_tree_pinned = node.tree_pins > 0;
        if !was_pinned {
            shard.unlink(idx);
            self.pinned_bytes.fetch_add(size, Ordering::Relaxed);
            self.pinned_objects.fetch_add(1, Ordering::Relaxed);
        }
        if !was_tree_pinned && now_tree_pinned {
            self.tree_pinned_bytes.fetch_add(size, Ordering::Relaxed);
        }
        Some((generation, charge))
    }

    /// Acquires a [`PinKind::Tree`] pin on `key` only if distinct `tree_pinned_bytes` stays within
    /// `max_tree_pinned_bytes`.
    ///
    /// Entries already holding at least one tree pin incur zero additional distinct bytes and
    /// therefore always succeed. Returns `false` if `key` is absent or the cap would be exceeded.
    pub fn pin_tree_within_cap(&self, key: Key, max_tree_pinned_bytes: u64) -> bool {
        self.pin_tree_within_cap_generation(key, max_tree_pinned_bytes)
            .is_some()
    }

    /// Acquires a tree pin within the byte cap and returns its residency generation.
    pub fn pin_tree_within_cap_generation(
        &self,
        key: Key,
        max_tree_pinned_bytes: u64,
    ) -> Option<u64> {
        let mut shard = self.shards[Self::shard_index(&key)].lock();
        let &idx = shard.index.get(&key)?;
        let node = shard.node(idx)?;
        let size = node.size;
        let already_tree_pinned = node.tree_pins > 0;

        if !already_tree_pinned {
            let reserved = self
                .tree_pinned_bytes
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                    let next = current.checked_add(size)?;
                    (next <= max_tree_pinned_bytes).then_some(next)
                })
                .is_ok();
            if !reserved {
                return None;
            }
        }

        let node = shard.node_mut(idx)?;
        let generation = node.generation;
        let was_pinned = node.is_pinned();
        node.tree_pins = node.tree_pins.saturating_add(1);
        if !was_pinned {
            shard.unlink(idx);
            self.pinned_bytes.fetch_add(size, Ordering::Relaxed);
            self.pinned_objects.fetch_add(1, Ordering::Relaxed);
        }
        Some(generation)
    }

    /// Releases one pin of `kind` from `key`, returning `false` if `key` is absent or had no pin
    /// of `kind`.
    pub fn unpin(&self, key: Key, kind: PinKind) -> bool {
        self.unpin_inner(key, kind, None)
    }

    /// Releases a pin only if the residency generation still matches.
    pub fn unpin_generation(&self, key: Key, kind: PinKind, generation: u64) -> bool {
        self.unpin_inner(key, kind, Some(generation))
    }

    fn unpin_inner(&self, key: Key, kind: PinKind, generation: Option<u64>) -> bool {
        let stamp = self.next_stamp();
        let mut shard = self.shards[Self::shard_index(&key)].lock();
        let Some(&idx) = shard.index.get(&key) else {
            return false;
        };
        let Some(node) = shard.node_mut(idx) else {
            return false;
        };
        if generation.is_some_and(|expected| node.generation != expected) {
            return false;
        }
        let size = node.size;
        let was_pinned = node.is_pinned();
        let was_tree_pinned = node.tree_pins > 0;
        match kind {
            PinKind::Lease => {
                if node.lease_pins == 0 {
                    return false;
                }
                node.lease_pins -= 1;
            }
            PinKind::Tree => {
                if node.tree_pins == 0 {
                    return false;
                }
                node.tree_pins -= 1;
            }
        }
        let now_pinned = node.is_pinned();
        let now_tree_pinned = node.tree_pins > 0;

        if was_tree_pinned && !now_tree_pinned {
            let _ = self.tree_pinned_bytes.fetch_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |current| Some(current.saturating_sub(size)),
            );
        }
        if was_pinned && !now_pinned {
            self.unpin_object();
            let _ =
                self.pinned_bytes
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                        Some(current.saturating_sub(size))
                    });
            node.stamp = stamp;
            shard.link_front(idx);
            self.evictable.notify_waiters();
        }
        true
    }

    pub(crate) const fn evictable(&self) -> &Notify {
        &self.evictable
    }

    /// Evicts unpinned entries in global LRU order until `size_bytes <= target_bytes` or no
    /// unpinned entries remain.
    ///
    /// Each step inspects the oldest unpinned tail across all 16 shards (without holding two shard
    /// locks simultaneously) and pops from the shard with the smallest stamp.
    pub fn evict_unpinned_until(&self, target_bytes: u64) -> Vec<EvictedEntry<Key>> {
        self.try_evict_unpinned_until(target_bytes, &mut |_| Ok::<_, std::convert::Infallible>(()))
            .unwrap_or_else(|never| match never {})
    }

    /// Evicts entries after `before_remove` succeeds for each key under its shard lock.
    ///
    /// # Errors
    ///
    /// Returns the callback error immediately; earlier evictions remain applied.
    pub fn try_evict_unpinned_until<E>(
        &self,
        target_bytes: u64,
        before_remove: &mut dyn FnMut(Key) -> Result<(), E>,
    ) -> Result<Vec<EvictedEntry<Key>>, E> {
        let mut evicted = Vec::new();
        while self.size_bytes.load(Ordering::Acquire) > target_bytes {
            let mut best: Option<(usize, u64)> = None;
            for (shard_idx, shard_lock) in self.shards.iter().enumerate() {
                let Some(stamp) = shard_lock.lock().oldest_unpinned_stamp() else {
                    continue;
                };
                if best.is_none_or(|(_, best_stamp)| stamp < best_stamp) {
                    best = Some((shard_idx, stamp));
                }
            }
            let Some((winner_idx, _)) = best else {
                break;
            };

            let popped = {
                let mut shard = self.shards[winner_idx].lock();
                if self.size_bytes.load(Ordering::Acquire) <= target_bytes {
                    break;
                }
                if let Some(node) = shard.tail.and_then(|idx| shard.node(idx)) {
                    before_remove(node.key)?;
                }
                shard.pop_unpinned_tail()
            };

            let Some((key, size)) = popped else {
                continue;
            };
            let _ = self
                .size_bytes
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                    Some(current.saturating_sub(size))
                });
            let _ =
                self.entry_count
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                        Some(current.saturating_sub(1))
                    });
            self.evictions.fetch_add(1, Ordering::Relaxed);
            self.evicted_bytes.fetch_add(size, Ordering::Relaxed);
            evicted.push(EvictedEntry { key, size });
        }
        Ok(evicted)
    }

    /// Removes `key` from the index without recording an eviction (e.g., when a file vanished).
    pub fn remove(&self, key: Key) -> Option<u64> {
        self.remove_inner(key, None)
    }

    /// Removes only the observed generation, preserving replacement pins and accounting.
    pub fn remove_if_generation(&self, key: Key, generation: u64) -> Option<u64> {
        self.remove_inner(key, Some(generation))
    }

    fn remove_inner(&self, key: Key, generation: Option<u64>) -> Option<u64> {
        self.remove_inner_with(key, generation, || Ok::<_, std::convert::Infallible>(()))
            .unwrap_or_else(|never| match never {})
    }

    fn remove_inner_with<E>(
        &self,
        key: Key,
        generation: Option<u64>,
        before_remove: impl FnOnce() -> Result<(), E>,
    ) -> Result<Option<u64>, E> {
        let mut shard = self.shards[Self::shard_index(&key)].lock();
        let Some(&idx) = shard.index.get(&key) else {
            return Ok(None);
        };
        let Some(node) = shard.node(idx) else {
            return Ok(None);
        };
        if generation.is_some_and(|expected| node.generation != expected) {
            return Ok(None);
        }
        before_remove()?;
        let (size, was_pinned, was_tree_pinned) = (node.size, node.is_pinned(), node.tree_pins > 0);
        shard.index.remove(&key);
        shard.unlink(idx);
        shard.free_slot(idx);
        let _ = self
            .size_bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_sub(size))
            });
        let _ = self
            .entry_count
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_sub(1))
            });
        if was_pinned {
            self.unpin_object();
            let _ =
                self.pinned_bytes
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                        Some(current.saturating_sub(size))
                    });
        }
        if was_tree_pinned {
            let _ = self.tree_pinned_bytes.fetch_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |current| Some(current.saturating_sub(size)),
            );
        }
        Ok(Some(size))
    }

    /// Returns total resident bytes tracked in the index (pinned plus unpinned).
    #[must_use]
    pub fn size_bytes(&self) -> u64 {
        self.size_bytes.load(Ordering::Acquire)
    }

    /// Returns total bytes across entries with at least one lease or tree pin.
    #[must_use]
    pub fn pinned_bytes(&self) -> u64 {
        self.pinned_bytes.load(Ordering::Relaxed)
    }

    /// Returns the number of resident entries with at least one lease or tree pin.
    #[must_use]
    pub fn pinned_objects(&self) -> u64 {
        self.pinned_objects.load(Ordering::Relaxed)
    }

    fn unpin_object(&self) {
        let _ = self
            .pinned_objects
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                Some(count.saturating_sub(1))
            });
    }

    /// Returns total distinct bytes across entries with at least one tree pin.
    #[must_use]
    pub fn tree_pinned_bytes(&self) -> u64 {
        self.tree_pinned_bytes.load(Ordering::Relaxed)
    }

    /// Returns cumulative evicted entry count.
    #[must_use]
    pub fn evictions(&self) -> u64 {
        self.evictions.load(Ordering::Relaxed)
    }

    /// Returns cumulative evicted byte count.
    #[must_use]
    pub fn evicted_bytes(&self) -> u64 {
        self.evicted_bytes.load(Ordering::Relaxed)
    }

    /// Returns the number of indexed entries.
    #[must_use]
    pub fn len(&self) -> u64 {
        self.entry_count.load(Ordering::Relaxed)
    }

    /// Returns `true` when no entries are indexed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{EvictedEntry, IndexKey, InsertOutcome, PinKind, SHARD_COUNT, ShardedLru};

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    struct Key {
        label: &'static [u8],
        shard: u8,
    }

    impl IndexKey for Key {
        fn shard_byte(&self) -> u8 {
            self.shard
        }
    }

    fn key(label: &'static [u8], shard: u8) -> (Key, u64) {
        (
            Key {
                label,
                shard: shard << 4,
            },
            label.len() as u64,
        )
    }

    #[test]
    fn shards_span_all_sixteen_first_nibbles() {
        let mut seen = [false; SHARD_COUNT];
        for i in 0_u8..16 {
            let (key, _) = key(b"shard", i);
            seen[ShardedLru::shard_index(&key)] = true;
        }
        assert!(seen.iter().all(|present| *present));
    }

    #[test]
    fn duplicate_insert_touches_without_inflating_size_or_evictions() {
        let lru = ShardedLru::new();
        let (k, size) = key(b"dup-blob", 0);
        assert_eq!(lru.insert(k, size), InsertOutcome::Inserted { size });
        assert_eq!(lru.insert(k, size), InsertOutcome::AlreadyPresent);
        assert_eq!(lru.size_bytes(), size);
        assert_eq!(lru.len(), 1);
        assert_eq!(lru.evictions(), 0);
        assert_eq!(lru.evicted_bytes(), 0);
    }

    #[test]
    fn pinned_objects_count_distinct_residencies_including_zero_size() {
        let lru = ShardedLru::new();
        let (empty, _) = key(b"empty", 0);
        let (other, size) = key(b"other", 1);
        assert_eq!(lru.pinned_objects(), 0);

        lru.insert(empty, 0);
        assert!(lru.pin(empty, PinKind::Lease));
        assert!(lru.pin_tree_within_cap(empty, 0));
        lru.insert_pinned(empty, 0, PinKind::Lease);
        assert_eq!(lru.pinned_objects(), 1);
        assert_eq!(lru.pinned_bytes(), 0);

        lru.insert_pinned(other, size, PinKind::Tree);
        assert_eq!(lru.pinned_objects(), 2);
        assert!(lru.unpin(empty, PinKind::Lease));
        assert!(lru.unpin(empty, PinKind::Tree));
        assert_eq!(lru.pinned_objects(), 2);
        assert!(lru.unpin(empty, PinKind::Lease));
        assert_eq!(lru.pinned_objects(), 1);

        lru.insert_pinned(empty, 0, PinKind::Tree);
        assert_eq!(lru.pinned_objects(), 2);
        assert_eq!(lru.remove(empty), Some(0));
        assert_eq!(lru.pinned_objects(), 1);
        assert!(!lru.unpin(empty, PinKind::Tree));
        assert_eq!(lru.remove(other), Some(size));
        assert_eq!(lru.pinned_objects(), 0);

        lru.insert(empty, 0);
        assert!(lru.pin_tree_within_cap(empty, 0));
        assert_eq!(lru.pinned_objects(), 1);
        assert!(lru.unpin(empty, PinKind::Tree));
        assert_eq!(lru.pinned_objects(), 0);
        assert_eq!(lru.remove(empty), Some(0));
        assert_eq!(lru.pinned_objects(), 0);
    }

    #[test]
    fn stale_generation_cannot_remove_republished_pins() {
        let lru = Arc::new(ShardedLru::new());
        let (key, size) = key(b"republished", 1);
        lru.insert(key, size);
        let observed = lru.pin_resident(key).expect("resident entry");
        let generation = observed.generation;
        drop(observed);
        assert_eq!(lru.evict_unpinned_until(0).len(), 1);

        lru.insert_pinned(key, size, PinKind::Lease);
        assert!(lru.pin(key, PinKind::Tree));
        assert_eq!(lru.remove_if_generation(key, generation), None);
        assert_eq!(lru.size_bytes(), size);
        assert_eq!(lru.len(), 1);
        assert_eq!(lru.pinned_bytes(), size);
        assert_eq!(lru.tree_pinned_bytes(), size);
        assert!(lru.evict_unpinned_until(0).is_empty());
        assert!(lru.unpin(key, PinKind::Lease));
        assert_eq!(lru.pinned_bytes(), size);
        assert!(lru.unpin(key, PinKind::Tree));
        assert_eq!(lru.pinned_bytes(), 0);
        assert_eq!(lru.tree_pinned_bytes(), 0);
        assert_eq!(lru.evict_unpinned_until(0).len(), 1);
    }

    #[test]
    fn stale_residency_guard_cannot_release_replacement_pin() {
        let lru = Arc::new(ShardedLru::new());
        let (key, size) = key(b"externally-deleted", 2);
        lru.insert(key, size);
        let observed = lru.pin_resident(key).expect("resident entry");
        assert!(lru.evict_unpinned_until(0).is_empty());
        assert_eq!(observed.remove_missing(), Some(size));
        lru.insert_pinned(key, size, PinKind::Lease);

        assert_eq!(observed.remove_missing(), None);
        drop(observed);
        assert_eq!(lru.pinned_bytes(), size);
        assert!(lru.evict_unpinned_until(0).is_empty());
        assert!(lru.unpin(key, PinKind::Lease));
        assert!(!lru.unpin(key, PinKind::Lease));
        assert_eq!(lru.pinned_bytes(), 0);
        assert_eq!(lru.evict_unpinned_until(0).len(), 1);
    }

    #[test]
    fn evicts_oldest_across_shards_and_respects_touch() {
        let lru = ShardedLru::new();
        let (k1, s1) = key(b"alpha-item", 3);
        let (k2, s2) = key(b"beta-item", 4);
        let (k3, s3) = key(b"gamma-item", 5);

        lru.insert(k1, s1);
        lru.insert(k2, s2);
        lru.insert(k3, s3);

        // Touch k1 so k2 becomes the global oldest.
        assert!(lru.touch(k1));

        let target = s1 + s3;
        let evicted = lru.evict_unpinned_until(target);
        assert_eq!(evicted, vec![EvictedEntry { key: k2, size: s2 }]);
        assert!(!lru.contains(k2));
        assert!(lru.contains(k1));
        assert!(lru.contains(k3));
        assert_eq!(lru.size_bytes(), target);
        assert_eq!(lru.evictions(), 1);
        assert_eq!(lru.evicted_bytes(), s2);
    }

    #[test]
    fn pinned_entries_are_skipped_until_unpinned() {
        let lru = ShardedLru::new();
        let (k1, s1) = key(b"pinned-oldest", 6);
        let (k2, s2) = key(b"unpinned-newer", 7);

        assert_eq!(
            lru.insert_pinned(k1, s1, PinKind::Lease),
            InsertOutcome::Inserted { size: s1 }
        );
        lru.insert(k2, s2);
        assert_eq!(lru.pinned_bytes(), s1);

        // Only k2 can be evicted while k1 is pinned.
        let evicted = lru.evict_unpinned_until(0);
        assert_eq!(evicted, vec![EvictedEntry { key: k2, size: s2 }]);
        assert!(lru.contains(k1));
        assert_eq!(lru.size_bytes(), s1);

        // Unpinning returns k1 to the evictable chain.
        assert!(lru.unpin(k1, PinKind::Lease));
        assert_eq!(lru.pinned_bytes(), 0);
        let evicted_after = lru.evict_unpinned_until(0);
        assert_eq!(evicted_after, vec![EvictedEntry { key: k1, size: s1 }]);
        assert!(lru.is_empty());
        assert_eq!(lru.size_bytes(), 0);
    }

    #[test]
    fn tree_pins_track_zero_to_one_transitions_and_cap() {
        let lru = ShardedLru::new();
        let (k1, s1) = key(b"tree-blob-1", 8);
        let (k2, s2) = key(b"tree-blob-2-longer", 9);
        lru.insert(k1, s1);
        lru.insert(k2, s2);

        let cap = s1 + s2 - 1;
        assert!(lru.pin_tree_within_cap(k1, cap));
        assert_eq!(lru.tree_pinned_bytes(), s1);

        // Adding another tree pin to the same entry succeeds even when cap is tighter.
        assert!(lru.pin_tree_within_cap(k1, s1));
        assert_eq!(lru.tree_pinned_bytes(), s1);

        // Pinning k2 would exceed cap.
        assert!(!lru.pin_tree_within_cap(k2, cap));
        assert_eq!(lru.tree_pinned_bytes(), s1);

        // First unpin leaves one tree pin remaining; second drops tree_pinned_bytes to 0.
        assert!(lru.unpin(k1, PinKind::Tree));
        assert_eq!(lru.tree_pinned_bytes(), s1);
        assert!(lru.unpin(k1, PinKind::Tree));
        assert_eq!(lru.tree_pinned_bytes(), 0);
        assert_eq!(lru.pinned_bytes(), 0);
    }

    #[test]
    fn startup_order_evicts_smallest_stamp_first() {
        let lru = ShardedLru::new();
        let (k1, s1) = key(b"startup-newer", 10);
        let (k2, s2) = key(b"startup-oldest", 10);
        let (k3, s3) = key(b"startup-middle", 12);

        lru.insert_with_stamp(k1, s1, 300);
        lru.insert_with_stamp(k2, s2, 100);
        lru.insert_with_stamp(k3, s3, 200);
        lru.rebuild_startup_order();

        let evicted = lru.evict_unpinned_until(s1);
        assert_eq!(
            evicted,
            vec![
                EvictedEntry { key: k2, size: s2 },
                EvictedEntry { key: k3, size: s3 },
            ]
        );
    }
}
