//! The worker rootfs identities each fleet can serve now.

use gang_types::{ActionEnvironment, FleetSet};

use crate::workers::WorkerRegistry;

/// What each fleet can serve: the identity it is configured with, which it launches, and every
/// identity reported by a connected worker that is not being retired for good.
///
/// During a rollout a fleet serves both its old and its new identity. An action pinned to an
/// identity none of its candidate fleets serves can never run.
#[derive(Debug, Clone, Copy)]
pub struct Servable<'a> {
    workers: &'a WorkerRegistry,
}

impl<'a> Servable<'a> {
    /// The identities served given the registry's configured and connected identities.
    #[must_use]
    pub const fn new(workers: &'a WorkerRegistry) -> Self {
        Self { workers }
    }

    /// The fleets that can run an action pinned to `pin`, among `candidates`.
    #[must_use]
    pub fn fleets_serving(&self, pin: &ActionEnvironment, candidates: FleetSet) -> FleetSet {
        let mut serving = FleetSet::EMPTY;
        for fleet in candidates {
            if self.workers.serves(fleet, pin) {
                serving.insert(fleet);
            }
        }
        serving
    }

    /// The distinct identities `candidates` serve now, sorted.
    #[must_use]
    pub fn offered(&self, candidates: FleetSet) -> Vec<String> {
        self.workers.served(candidates)
    }
}
