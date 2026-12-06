//! Names for the per-identity grace timers of queued pinned actions.

use std::collections::BTreeMap;

use gang_types::ActionEnvironment;

/// Interns the rootfs identities whose grace timer is armed, so a timer is keyed by a small id.
///
/// An identity has an id exactly while its timer is armed, and the id returns to a free list when
/// the timer is disarmed or fires. Ids are therefore bounded by the identities that queued pinned
/// actions wait on, never by the identities ever seen.
#[derive(Debug, Default)]
pub(crate) struct RootfsGraces {
    ids: BTreeMap<ActionEnvironment, u32>,
    names: Vec<Option<ActionEnvironment>>,
    free: Vec<u32>,
}

impl RootfsGraces {
    /// The id of `identity` while its grace timer is armed.
    pub(crate) fn id(&self, identity: &ActionEnvironment) -> Option<u32> {
        self.ids.get(identity).copied()
    }

    /// The identity an armed id stands for.
    pub(crate) fn name(&self, id: u32) -> Option<&ActionEnvironment> {
        self.names.get(usize::try_from(id).ok()?)?.as_ref()
    }

    /// The id of `identity`, interning it if needed. It is `None` only when 2^32 identities wait
    /// at once, which needs as many queued actions; the caller then fails the waiting actions
    /// rather than leave them without a timer.
    pub(crate) fn acquire(&mut self, identity: &ActionEnvironment) -> Option<u32> {
        if let Some(id) = self.id(identity) {
            return Some(id);
        }
        let id = if let Some(id) = self.free.pop() {
            id
        } else {
            let id = u32::try_from(self.names.len()).ok()?;
            self.names.push(None);
            id
        };
        *self.names.get_mut(usize::try_from(id).ok()?)? = Some(identity.clone());
        self.ids.insert(identity.clone(), id);
        Some(id)
    }

    /// Frees `id` once its timer is disarmed or has fired.
    pub(crate) fn release(&mut self, id: u32) {
        let Some(slot) = usize::try_from(id)
            .ok()
            .and_then(|slot| self.names.get_mut(slot))
        else {
            return;
        };
        if let Some(identity) = slot.take() {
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
            let id = graces.acquire(&name).expect("id");
            assert_eq!(graces.name(id), Some(&name));
            assert_eq!(graces.acquire(&name), Some(id), "stable while armed");
            graces.release(id);
            assert_eq!(graces.id(&name), None);
        }
        assert_eq!(
            graces.names.len(),
            1,
            "one slot served every identity in turn"
        );
    }
}
