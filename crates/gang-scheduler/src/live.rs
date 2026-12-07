//! The live usage bounding each history key while its attempts run.

use std::collections::BTreeSet;
use std::collections::HashMap;

use crate::attempts::AttemptKey;
use crate::sketch::{LiveUsage, SketchKey};

/// The largest live usage of each history key's running attempts, kept incrementally.
///
/// It is a view derived from the running attempts, which own their measurements: every report,
/// end and loss of a running attempt replaces or removes that attempt's values here, and nothing
/// else writes it. It is never persisted; attempts do not outlive the controller, so it starts
/// empty with them.
///
/// Per key and dimension it keeps an ordered set of `(value, attempt)`, so a report or an end
/// costs `O(log n)` for the key's `n` running attempts and the bound is the set's last element.
/// A B-tree rather than a sorted `Vec` keeps a report on a busy key from shifting `O(n)` entries.
/// Zero values, which measure nothing, are not stored, and a key without values is dropped.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct LiveIndex {
    keys: HashMap<SketchKey, KeyIndex>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct KeyIndex {
    cpu_millicores: BTreeSet<(u64, AttemptKey)>,
    memory_kb: BTreeSet<(u64, AttemptKey)>,
}

impl KeyIndex {
    fn usage(&self) -> LiveUsage {
        LiveUsage {
            cpu_millicores: self.cpu_millicores.last().map_or(0, |&(value, _)| value),
            memory_kb: self.memory_kb.last().map_or(0, |&(value, _)| value),
        }
    }

    fn is_empty(&self) -> bool {
        self.cpu_millicores.is_empty() && self.memory_kb.is_empty()
    }

    fn replace(&mut self, attempt: AttemptKey, old: LiveUsage, new: LiveUsage) {
        replace_value(
            &mut self.cpu_millicores,
            attempt,
            old.cpu_millicores,
            new.cpu_millicores,
        );
        replace_value(&mut self.memory_kb, attempt, old.memory_kb, new.memory_kb);
    }
}

fn replace_value(set: &mut BTreeSet<(u64, AttemptKey)>, attempt: AttemptKey, old: u64, new: u64) {
    if old == new {
        return;
    }
    if old > 0 {
        set.remove(&(old, attempt));
    }
    if new > 0 {
        set.insert((new, attempt));
    }
}

impl LiveIndex {
    /// The live usage bounding `key`: the largest of each dimension over its running attempts.
    pub(crate) fn usage(&self, key: &SketchKey) -> LiveUsage {
        self.keys
            .get(key)
            .map_or_else(LiveUsage::default, KeyIndex::usage)
    }

    /// Replaces `attempt`'s contribution to `key`, `old` until now, with `new`.
    pub(crate) fn replace(
        &mut self,
        key: &SketchKey,
        attempt: AttemptKey,
        old: LiveUsage,
        new: LiveUsage,
    ) {
        if let Some(index) = self.keys.get_mut(key) {
            index.replace(attempt, old, new);
            if index.is_empty() {
                self.keys.remove(key);
            }
            return;
        }
        let mut index = KeyIndex::default();
        index.replace(attempt, LiveUsage::default(), new);
        if !index.is_empty() {
            self.keys.insert(key.clone(), index);
        }
    }
}
