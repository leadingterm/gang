//! One fleet as a reconcile pass sees it: its configuration, its supply, and its outlook.

use std::collections::BTreeMap;
use std::time::Duration;

use gang_clock::Timestamp;
use gang_config::FleetPolicy;
use gang_spi::{FleetSupply, LaunchTemplateVersion};
use gang_types::InstanceId;

use crate::{Demand, StartupHold};

/// The connected workers and in-service unconnected instances of a fleet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WorkerCounts {
    /// Connected workers that are busy.
    pub busy: u32,
    /// Connected workers that are idle.
    pub idle: u32,
    /// Connected workers that are draining.
    pub draining: u32,
    /// In-service instances without a worker.
    pub unconnected: u32,
    /// Actions running on all workers, including draining workers.
    pub running: u32,
}

/// What one fleet's queue and demand came to in the latest pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FleetOutlook {
    /// The instances the work needs, raised to the minimum in force.
    pub needed: u32,
    /// The fewest instances the fleet keeps at this pass: `min_instances` raised by any scheduled
    /// minimum in force.
    pub minimum: u32,
    /// The demand charged to the fleet: its attributed queued actions and the running actions of
    /// its non-draining workers.
    pub demand: Demand,
    /// The queued actions attributed to the fleet. Exclusive: each placeable action counts for
    /// one fleet only.
    pub queued: u32,
    /// The queued actions that name the fleet as a candidate. Non-exclusive: one action can count
    /// for several fleets.
    pub candidates: u32,
    /// Measured launch-to-worker readiness; absent until this term observes a sample.
    pub readiness: Option<Duration>,
    /// Latest predicted start of an attributed queued action at planned capacity.
    pub expected_wait: Option<Duration>,
    /// Persistent offered load in tenths of a worker-equivalent.
    pub load: Option<u32>,
    /// Transient work in worker-equivalent seconds.
    pub backlog: Option<Duration>,
    /// Instantaneous serving resource occupancy in permille; measured zero is retained.
    pub utilization: Option<u16>,
    /// The fleet's workers, unconnected instances, and running actions.
    pub workers: WorkerCounts,
}

/// One fleet in a pass: its owned policy, the provisioner supply the caller refreshes before the
/// pass, and the outlook and boot-grace verdicts the reconciler writes.
#[derive(Debug, Clone)]
pub struct FleetPass {
    /// The fleet's policy.
    pub policy: FleetPolicy,
    /// The provisioner's supply of the fleet, refreshed by the caller before the pass.
    pub supply: FleetSupply,
    /// The outlook of the fleet, written by the pass.
    pub outlook: FleetOutlook,
    /// For each instance of `supply`, in order, whether it has been in service without a worker
    /// for at least `boot_grace` by both clocks; written by the pass.
    pub past_boot_grace: Vec<bool>,
    /// Sorted physical instances owned by a draining previous engine. They count as live,
    /// but provide no usable or booting capacity and may not be selected for termination.
    pub handover_protected: Vec<gang_types::InstanceId>,
    /// The leader's observed rollout progress, when generation is known.
    pub rollout: Option<FleetRollout>,
    /// Why the fleet buys at a reduced pace because its new instances never served; written by
    /// the pass.
    pub startup: Option<StartupHold>,
}

/// Observed progress towards a fleet's provider launch generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FleetRollout {
    /// The target launch generation.
    pub generation: BTreeMap<String, LaunchTemplateVersion>,
    /// Provider-visible stale members, including members being removed.
    pub stale: u32,
    /// Whether this generation began with stale members.
    pub replacement_required: bool,
    /// Absolute deadline for the rollout.
    pub deadline: Timestamp,
    /// Absolute deadline for the first completed replacement.
    pub first_replacement_deadline: Timestamp,
    /// Current, dispatch-eligible workers added since rollout start, once removal is observed.
    pub current_workers: Vec<InstanceId>,
    /// The reason the rollout needs attention, if any.
    pub stalled: Option<RolloutStall>,
}

/// Why a fleet rollout has not completed on time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RolloutStall {
    /// The identified stale member is still draining at its bound.
    Drain(InstanceId),
    /// A stale, cordoned member outlived its role-only certificate and reconnect grace.
    Unbound(InstanceId),
    /// The identified stale member was authorized for retirement but has not been removed.
    Removal(InstanceId),
    /// The rollout deadline passed with stale members remaining.
    Deadline,
    /// Surge was disabled, leaving no reserved replacement capacity.
    SurgeDisabled,
}

impl FleetPass {
    /// A fleet for a pass, with the default supply and the default outlook.
    #[must_use]
    pub fn new(policy: FleetPolicy) -> Self {
        Self {
            policy,
            supply: FleetSupply::default(),
            outlook: FleetOutlook::default(),
            past_boot_grace: Vec::new(),
            handover_protected: Vec::new(),
            rollout: None,
            startup: None,
        }
    }

    /// Whether the instances the fleet requests beyond those that exist will not arrive: the
    /// provider failed to launch them, or a hold on the fleet allows at most a probe.
    pub(crate) fn supply_blocked(&self) -> bool {
        self.supply.launch_failure.is_some() || self.startup.is_some()
    }
}
