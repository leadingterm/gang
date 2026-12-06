//! Names for the per-identity grace timers of queued pinned actions.

use std::collections::BTreeMap;

use gang_types::ActionEnvironment;

/// Interns the rootfs identities whose grace timer is armed, so a timer is keyed by a small id.
///
/// An identity has an id exactly while its timer is armed, and the id returns to a free list when
/// the timer is disarmed or fires. Ids are slots of an arena that grows only to the number of
/// identities armed at once, so naming a timer cannot fail.
#[derive(Debug, Default)]
pub(crate) struct RootfsGraces {
    ids: BTreeMap<ActionEnvironment, usize>,
    names: Vec<Option<ActionEnvironment>>,
    free: Vec<usize>,
}

impl RootfsGraces {
    /// The id of `identity` while its grace timer is armed.
    pub(crate) fn id(&self, identity: &ActionEnvironment) -> Option<usize> {
        self.ids.get(identity).copied()
    }

    /// The identity an armed id stands for.
    pub(crate) fn name(&self, id: usize) -> Option<&ActionEnvironment> {
        self.names.get(id)?.as_ref()
    }

    /// The id of `identity`, interning it if needed.
    pub(crate) fn acquire(&mut self, identity: &ActionEnvironment) -> usize {
        if let Some(id) = self.id(identity) {
            return id;
        }
        let id = self.free.pop().unwrap_or(self.names.len());
        if id == self.names.len() {
            self.names.push(None);
        }
        self.names[id] = Some(identity.clone());
        self.ids.insert(identity.clone(), id);
        id
    }

    /// Frees `id` once its timer is disarmed or has fired.
    pub(crate) fn release(&mut self, id: usize) {
        if let Some(identity) = self.names.get_mut(id).and_then(Option::take) {
            self.ids.remove(&identity);
            self.free.push(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(name: &str) -> ActionEnvironment {
        format!("host:{name}").parse().expect("identity")
    }

    #[test]
    fn ids_are_recycled_so_they_follow_the_waiting_identities_not_the_ones_ever_seen() {
        let mut graces = RootfsGraces::default();
        for round in 0..100 {
            let name = identity(&format!("rootfs-{round}"));
            let id = graces.acquire(&name);
            assert_eq!(graces.name(id), Some(&name));
            assert_eq!(graces.acquire(&name), id, "stable while armed");
            graces.release(id);
            assert_eq!(graces.id(&name), None);
        }
        assert_eq!(
            graces.names.len(),
            1,
            "one slot served every identity in turn"
        );
    }

    #[test]
    fn concurrent_identities_get_distinct_ids() {
        let mut graces = RootfsGraces::default();
        let (first, second) = (identity("a"), identity("b"));
        let (a, b) = (graces.acquire(&first), graces.acquire(&second));
        assert_ne!(a, b);
        graces.release(a);
        assert_eq!(graces.name(b), Some(&second));
        assert_eq!(graces.name(a), None);
    }
}
