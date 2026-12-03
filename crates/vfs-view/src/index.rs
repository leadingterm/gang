use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;

struct Indexed<Value> {
    value: Value,
    bytes: u64,
    recency: u128,
}

/// A byte-bounded interner for immutable directory values in one identity scope.
///
/// Repeated names preserve the interned value. Caller-owned handles can outlive eviction.
pub struct DirectoryIndex<Key, Value> {
    entries: HashMap<Key, Indexed<Value>>,
    order: BTreeMap<u128, Key>,
    recency: u128,
    used: u64,
    capacity: u64,
}

impl<Key: Copy + Eq + Hash, Value> DirectoryIndex<Key, Value> {
    /// Creates a directory index with the given byte budget.
    #[must_use]
    pub fn new(capacity: u64) -> Self {
        Self {
            entries: HashMap::new(),
            order: BTreeMap::new(),
            recency: 0,
            used: 0,
            capacity,
        }
    }

    /// Looks up an interned value and refreshes its recency.
    pub fn get(&mut self, key: Key) -> Option<&Value> {
        let entry = self.entries.get_mut(&key)?;
        self.recency += 1;
        self.order.remove(&entry.recency);
        self.order.insert(self.recency, key);
        entry.recency = self.recency;
        Some(&entry.value)
    }

    /// Interns an immutable value, returning the existing canonical value if already present.
    /// An over-budget value can still be returned but is not kept by the index.
    pub fn intern(&mut self, key: Key, value: Value, bytes: u64) -> Value
    where
        Value: Clone,
    {
        if let Some(existing) = self.get(key) {
            return existing.clone();
        }
        let bytes = bytes.max(1);
        let Some(available) = self.capacity.checked_sub(bytes) else {
            return value;
        };
        while self.used > available {
            let Some((_, oldest)) = self.order.pop_first() else {
                return value;
            };
            if let Some(removed) = self.entries.remove(&oldest) {
                self.used -= removed.bytes;
            }
        }
        self.recency += 1;
        self.used += bytes;
        self.order.insert(self.recency, key);
        self.entries.insert(
            key,
            Indexed {
                value: value.clone(),
                bytes,
                recency: self.recency,
            },
        );
        value
    }

    /// Removes `key` from the index, reclaiming its charged bytes.
    pub fn remove(&mut self, key: Key) -> Option<Value> {
        let removed = self.entries.remove(&key)?;
        self.order.remove(&removed.recency);
        self.used = self.used.saturating_sub(removed.bytes);
        Some(removed.value)
    }

    /// Returns whether an identity is interned without refreshing recency.
    #[must_use]
    pub fn contains(&self, key: Key) -> bool {
        self.entries.contains_key(&key)
    }

    /// Returns the number of currently interned values.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether any value is interned.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns currently charged bytes.
    #[must_use]
    pub const fn used_bytes(&self) -> u64 {
        self.used
    }

    /// Returns the byte budget.
    #[must_use]
    pub const fn capacity(&self) -> u64 {
        self.capacity
    }
}

#[cfg(test)]
mod tests {
    use super::DirectoryIndex;

    #[test]
    fn one_value_per_identity_evicting_the_least_recently_used() {
        let mut index = DirectoryIndex::new(6);
        assert_eq!(index.intern(1, "first", 3), "first");
        assert_eq!(index.intern(2, "second", 3), "second");
        assert_eq!(index.intern(1, "different", 3), "first");
        assert_eq!(index.intern(3, "third", 2), "third");
        assert_eq!(index.len(), 2);
        assert_eq!(index.used_bytes(), 5);
        assert!(index.contains(1));
        assert!(!index.contains(2));
        assert!(index.contains(3));
        assert_eq!(index.intern(4, "uncached", 7), "uncached");
        assert!(!index.contains(4));
        assert_eq!(index.used_bytes(), 5);
    }

    #[test]
    fn remove_evicts_entry_and_reclaims_bytes() {
        let mut index = DirectoryIndex::new(6);
        assert_eq!(index.intern(1, "first", 3), "first");
        assert_eq!(index.intern(2, "second", 2), "second");
        assert_eq!(index.remove(1), Some("first"));
        assert!(!index.contains(1));
        assert_eq!(index.remove(1), None);
        assert_eq!(index.len(), 1);
        assert_eq!(index.used_bytes(), 2);
        assert!(index.contains(2));
    }
}
