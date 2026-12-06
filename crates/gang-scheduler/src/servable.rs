//! The worker rootfs identities each fleet can serve now.

use gang_types::{ActionEnvironment, FleetCatalog, FleetSet, property};

use crate::workers::WorkerRegistry;

/// What each fleet can serve: the identity it is configured with, which it launches, and every
/// identity its connected workers report.
///
/// During a rollout a fleet serves both its old and its new identity; an unmanaged host serves
/// only what is connected. An action pinned to an identity no fleet serves can never run.
#[derive(Debug, Clone, Copy)]
pub struct Servable<'a> {
    catalog: &'a FleetCatalog,
    workers: &'a WorkerRegistry,
}

impl<'a> Servable<'a> {
    /// The identities served by `catalog`'s fleets given the connected `workers`.
    #[must_use]
    pub const fn new(catalog: &'a FleetCatalog, workers: &'a WorkerRegistry) -> Self {
        Self { catalog, workers }
    }

    /// The fleets that can run an action pinned to `pin`.
    #[must_use]
    pub fn fleets_serving(&self, pin: &ActionEnvironment) -> FleetSet {
        let mut serving = FleetSet::EMPTY;
        for (index, fleet) in self.catalog.fleets().iter().enumerate() {
            let launches = fleet.get(property::ACTION_ENVIRONMENT) == Some(pin.as_str());
            if launches || self.connected(index).any(|reported| reported == pin) {
                serving.insert(index);
            }
        }
        serving
    }

    /// The distinct identities served now, sorted.
    #[must_use]
    pub fn offered(&self) -> Vec<String> {
        let mut offered: Vec<String> = Vec::new();
        for (index, fleet) in self.catalog.fleets().iter().enumerate() {
            offered.extend(fleet.get(property::ACTION_ENVIRONMENT).map(str::to_owned));
            offered.extend(self.connected(index).map(ToString::to_string));
        }
        offered.sort_unstable();
        offered.dedup();
        offered
    }

    fn connected(&self, fleet: usize) -> impl Iterator<Item = &'a ActionEnvironment> {
        let workers = self.workers;
        workers
            .fleet_workers(fleet)
            .iter()
            .filter_map(move |&key| workers.get(key))
            .filter(|worker| worker.is_compatible() && worker.drain.can_take_slot())
            .filter_map(|worker| worker.environment.as_ref())
    }
}
