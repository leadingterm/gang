//! Pure, deterministic rate-based fleet reconciliation.
//!
//! Capacity is counted per physical instance. Controller cordon intent is authoritative;
//! connection-local self drains never grant the controller permission to resume a worker.

use std::num::NonZeroU32;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use gang_clock::{Tick, Timestamp};
use gang_config::{FleetPolicy, ScalingConfig};
use gang_spi::{
    FleetInstance, FleetSupply, InstanceGeneration, ObservedCapacity, TerminationMode, WorkerState,
};
use gang_types::health::CLIENT_REROUTE_BOUND;
use gang_types::{InstanceCapacities, InstanceId, InstanceLifecycle, NonZeroBytes, SaturatingInto};

use crate::activity::Activity;
use crate::demand::place;
use crate::fleet::{FleetOutlook, FleetPass, WorkerCounts};
use crate::hosted_snapshot::HostedSnapshot;
use crate::observations::{Observations, Seen};
use crate::pass_time::PassTime;
use crate::plan::{Action, DrainReason, NeedCause, Plan, PlanStep, TerminationCause};
use crate::profile::SourceProfiles;
use crate::startup::{self, FailedStart, Startup, StartupCause, StartupHold};
use crate::vectors::CapacityVector;
use crate::wait::{Capacity, WorkPlanner};

#[derive(Debug, Clone, Copy)]
struct Candidate {
    since: Tick,
    worker: usize,
    instance: usize,
    release_first: bool,
    /// The instance runs another rootfs than the fleet's: it goes before one that does not.
    stale: bool,
}

/// All connections contribute to physical occupancy, including partially applied cordons.
#[derive(Debug, Default, Clone, Copy)]
struct Hosted {
    worker: Option<usize>,
    standby: Option<usize>,
    idle_since: Option<Tick>,
    draining_since: Option<Tick>,
    serving: bool,
    rollout_ready: bool,
    busy: bool,
    running: u32,
    rootfs: Rootfs,
}

/// Which rootfs the workers of an instance run, relative to the fleet's configured identity.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Rootfs {
    /// No worker is connected.
    #[default]
    Unknown,
    /// A worker reports the fleet's identity.
    Current,
    /// No connected worker reports the fleet's identity and one reports another: no action
    /// pinned to the fleet's identity can run here, and the instance is due for replacement.
    Stale,
    /// Every connected worker reports no identity. Dispatch gives it no pinned work either, but
    /// nothing says it runs another rootfs, so it is not replaced for that.
    Unreported,
}

impl Hosted {
    fn add(&mut self, index: usize, seen: Seen, workers: &[WorkerState]) {
        let worker = &workers[index];
        self.running = self.running.saturating_add(worker.running_actions);
        self.rollout_ready |= rollout_ready(worker);
        self.worker = Some(
            self.worker
                .map_or(index, |previous| newest(index, previous, workers)),
        );
        if worker.placement.standby {
            if rollout_ready(worker) {
                self.standby = Some(
                    self.standby
                        .map_or(index, |previous| newest(index, previous, workers)),
                );
            }
            return;
        }
        match seen.activity {
            Activity::Busy => {
                self.serving = true;
                self.busy = true;
            }
            Activity::Idle => {
                self.serving = true;
                self.idle_since = Some(
                    self.idle_since
                        .map_or(seen.since, |since| since.max(seen.since)),
                );
            }
            Activity::Draining => {
                self.draining_since = Some(
                    self.draining_since
                        .map_or(seen.since, |since| since.max(seen.since)),
                );
            }
        }
    }
}

fn rollout_ready(worker: &WorkerState) -> bool {
    !worker.draining && !worker.paused
}

fn newest(a: usize, b: usize, workers: &[WorkerState]) -> usize {
    if (workers[a].last_seen, &workers[a].id) > (workers[b].last_seen, &workers[b].id) {
        a
    } else {
        b
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainKind {
    Worker,
    Surplus,
    Replacement,
    Irreversible,
    /// An idle instance on another rootfs, drained to make room for the fleet's: it is never
    /// resumed, or the pinned work it was drained for would never get supply.
    Rootfs,
}

#[derive(Debug, Clone, Copy)]
struct Draining {
    worker: usize,
    instance: usize,
    running: u32,
    end: Option<TerminationCause>,
    release_first: bool,
    kind: DrainKind,
    resumed: bool,
}

#[derive(Debug, Clone, Copy)]
struct Serving {
    worker: usize,
    instance: usize,
    running: u32,
    release_first: bool,
    rollout_ready: bool,
    standby: bool,
    instance_bound: Option<bool>,
    /// The rootfs of the instance's workers, relative to the fleet's.
    rootfs: Rootfs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    Usable,
    Transient,
    Retained,
    Ordered,
}

#[derive(Debug, Default, Clone, Copy)]
struct Census {
    live: u32,
    usable: u32,
    transient: u32,
    serving: u32,
    release_first: u32,
    busy_cordons: u32,
    replacing: u32,
    unconnected_cordon: bool,
    handover_retained: u32,
    /// Live instances no worker has registered on.
    unhosted: u32,
}

#[derive(Debug, Default)]
struct FleetCensus {
    census: Census,
    candidates: Range<usize>,
    draining: Range<usize>,
    serving: Range<usize>,
    orphans: usize,
}

#[derive(Debug, Clone, Copy)]
struct FleetView<'a> {
    index: usize,
    policy: &'a FleetPolicy,
    supply: &'a FleetSupply,
    needed: u32,
    minimum: u32,
    ceiling: u32,
    need: NeedCause,
    hold: Option<&'a StartupHold>,
}

impl FleetView<'_> {
    /// Whether the instances the fleet requests beyond those that exist will not arrive.
    fn supply_blocked(&self) -> bool {
        self.supply.launch_failure.is_some() || self.hold.is_some()
    }
}

/// What a pass of the generation rollout did for a fleet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rolled {
    /// The rollout planned a step or is waiting on one; the rest of the pass is skipped.
    Acted,
    /// The rollout planned nothing, but wants this many instances requested above the fleet's
    /// physical members while the provider refuses to launch them.
    Surging(u32),
    /// The rollout has nothing to do.
    Idle,
}

impl Rolled {
    fn acted(acted: bool) -> Self {
        if acted { Self::Acted } else { Self::Idle }
    }
}

#[derive(Debug, Clone, Copy)]
struct Pass<'a> {
    hosted: &'a HostedSnapshot,
    wall: Timestamp,
    now: Tick,
    demand_settled: bool,
}

/// Reused scratch and term-local observations. Physical cordons belong to the scheduler engine,
/// not this model; replacing a model preserves intent but starts a fresh dwell and rate history.
#[derive(Debug)]
pub struct Reconciler {
    observations: Observations,
    candidates: Vec<Candidate>,
    draining: Vec<Draining>,
    serving: Vec<Serving>,
    /// Owned repair identifiers are moved between successive plans, not cloned every pass.
    repair_workers: Vec<gang_types::WorkerId>,
    first_pass: Option<Tick>,
    first_wall: Option<Timestamp>,
    scaling: Arc<ScalingConfig>,
    running_reservations: Vec<crate::Demand>,
    planner: WorkPlanner,
    capacities: Vec<Capacity>,
    /// Whether queued work pinned to the fleet's rootfs is waiting, by fleet.
    pinned: Vec<bool>,
    /// The queued work pinned to the fleet's rootfs, by fleet: only workers reporting it can run it.
    pinned_demand: Vec<crate::Demand>,
    /// Per-instance sizing of each fleet, from the last capacity each instance type advertised;
    /// it outlives controller terms, whose snapshots start without observations.
    instance_capacities: Vec<InstanceCapacities>,
    census: Vec<FleetCensus>,
    readiness: Vec<Option<Duration>>,
    orphan_plan: Plan,
    startup: Startup,
}

impl Reconciler {
    /// Sizes physical-instance scratch for the configured fleet maxima.
    #[must_use]
    pub fn new(
        fleets: &[FleetPolicy],
        scaling: Arc<ScalingConfig>,
        profiles: SourceProfiles,
    ) -> Self {
        let capacity = fleets
            .iter()
            .map(|p| p.instances.max().get() as usize)
            .sum();
        let mut observations = Observations::new(fleets.len());
        observations.reserve_readiness(fleets.iter().map(|p| p.instances.max().get() as usize));
        Self {
            observations,
            candidates: Vec::with_capacity(capacity),
            draining: Vec::with_capacity(capacity),
            serving: Vec::with_capacity(capacity),
            repair_workers: Vec::with_capacity(capacity),
            first_pass: None,
            first_wall: None,
            planner: WorkPlanner::new(fleets, Arc::clone(&scaling), profiles),
            running_reservations: Vec::with_capacity(capacity),
            scaling,
            capacities: fleets
                .iter()
                .map(|p| Capacity {
                    live: 0,
                    standing: 0,
                    reliable: 0,
                    resumable: Vec::with_capacity(p.instances.max().get() as usize),
                    instances: Vec::with_capacity(p.instances.max().get() as usize),
                })
                .collect(),
            pinned: vec![false; fleets.len()],
            pinned_demand: vec![crate::Demand::default(); fleets.len()],
            instance_capacities: fleets
                .iter()
                .map(|p| InstanceCapacities::new(p.instance(), Arc::clone(&p.instance_types)))
                .collect(),
            census: (0..fleets.len()).map(|_| FleetCensus::default()).collect(),
            readiness: vec![None; fleets.len()],
            orphan_plan: Plan::new(),
            startup: Startup::new(fleets.len()),
        }
    }

    /// Whether `action`'s rootfs pin is one that none of its candidate fleets launches: it waits
    /// for workers of that rootfs that are already connected, which no scale-out can add.
    fn awaits_connected_rootfs(fleets: &[FleetPass], action: &gang_spi::QueuedDemand) -> bool {
        action.candidates.into_iter().all(|fleet| {
            fleets
                .get(fleet)
                .is_none_or(|pass| action.environment != pass.policy.action_environment)
        })
    }

    /// Attributes each queued action to the fleet that serves it first, charging that fleet's
    /// demand.
    fn attribute_queue(
        &mut self,
        fleets: &mut [FleetPass],
        snapshot: &gang_spi::SchedulerSnapshot,
    ) {
        for action in &snapshot.queued {
            if Self::awaits_connected_rootfs(fleets, action) {
                // It runs on the workers of its own rootfs that are connected; no launch adds
                // one, so it charges no demand, but the projection queues it on its fleet.
                self.planner
                    .attribute(action.candidates.into_iter().next(), action.candidates);
                continue;
            }
            for index in action.candidates {
                if let Some(fleet) = fleets.get_mut(index) {
                    fleet.outlook.candidates = fleet.outlook.candidates.saturating_add(1);
                }
            }
            let chosen = place(action.candidates, action.resources, |index| {
                fleets.get(index).map(|fleet| {
                    let capacity = &self.capacities[index];
                    let usable = capacity.reliable.saturating_add(capacity.draining());
                    // The same rule the fleet's purchases obey, from a different base: placement
                    // counts what the fleet can host now (`usable`, and its unhosted instances),
                    // purchases what the fleet has requested (`desired`, and its unborn ones).
                    let limit = match (&fleet.supply.launch_failure, &fleet.startup) {
                        (Some(_), _) => usable,
                        (None, Some(hold)) => {
                            startup::ceiling(Some(hold), usable, self.census[index].census.unhosted)
                                .min(fleet.policy.instances.max().get())
                        }
                        (None, None) => fleet.policy.instances.max().get(),
                    };
                    (&fleet.policy, fleet.outlook.demand, limit)
                })
            });
            self.planner.attribute(chosen, action.candidates);
            if let Some((index, fleet)) =
                chosen.and_then(|index| Some((index, fleets.get_mut(index)?)))
            {
                fleet.outlook.demand.add_queued(action.resources);
                fleet.outlook.queued = fleet.outlook.queued.saturating_add(1);
                if action.environment == fleet.policy.action_environment {
                    self.pinned_demand[index].add_queued(action.resources);
                }
            }
        }
    }

    /// Records which fleets have queued work pinned to the rootfs they are configured with: the
    /// work only workers reporting that identity can run. Work pinned to another identity is
    /// waiting for the workers of that identity already connected; no launch can serve it.
    fn note_pinned(&mut self, fleets: &[FleetPass], snapshot: &gang_spi::SchedulerSnapshot) {
        self.pinned.fill(false);
        self.pinned_demand.fill(crate::Demand::default());
        for action in &snapshot.queued {
            for fleet in action.candidates {
                if let (Some(pinned), Some(pass)) = (self.pinned.get_mut(fleet), fleets.get(fleet))
                    && action.environment == pass.policy.action_environment
                {
                    *pinned = true;
                }
            }
        }
    }

    /// A skipped pass breaks observed dwell and quiet continuity, not cordons or rate gauges.
    pub fn interrupt(&mut self) {
        self.observations.interrupt();
        self.planner.interrupt();
    }

    /// Maximum concurrent worker replacements per fleet.
    #[must_use]
    pub fn surge(&self) -> u16 {
        self.scaling.max_cordons
    }

    /// Clears and fills `plan` and each fleet's outlook using a single observed pass time.
    /// Queue attribution remains first-fit in configured fleet order.
    pub fn reconcile(
        &mut self,
        fleets: &mut [FleetPass],
        hosted: &HostedSnapshot,
        time: PassTime,
        plan: &mut Plan,
    ) {
        let PassTime { wall, now } = time;
        self.first_wall.get_or_insert(wall);
        let first = *self.first_pass.get_or_insert(now);
        let pass = Pass {
            hosted,
            wall,
            now,
            demand_settled: now.saturating_duration_since(first) >= CLIENT_REROUTE_BOUND,
        };
        let snapshot = hosted.snapshot();
        observe_capacities(
            &mut self.instance_capacities,
            fleets,
            &snapshot.observed_capacity,
        );
        self.repair_workers.clear();
        for step in plan.steps.drain(..) {
            if let Action::ReinforceDrain(worker) = step.action {
                self.repair_workers.push(worker);
            }
        }
        plan.at = wall;
        self.observations.begin_pass();
        self.planner.begin_pass();
        self.candidates.clear();
        self.draining.clear();
        self.serving.clear();
        for capacity in &mut self.capacities {
            capacity.instances.clear();
            capacity.resumable.clear();
        }
        for fleet in fleets.iter_mut() {
            fleet.outlook = FleetOutlook::default();
            fleet.past_boot_grace.clear();
            fleet
                .past_boot_grace
                .resize(fleet.supply.instances.len(), false);
        }
        self.note_pinned(fleets, snapshot);
        self.charge_running(fleets, hosted);
        let mut orphan_plan = std::mem::take(&mut self.orphan_plan);
        self.classify_all(fleets, &pass, &mut orphan_plan);
        self.attribute_queue(fleets, snapshot);
        self.planner
            .plan(fleets, hosted, time, &self.capacities, &self.readiness);
        let mut orphans = orphan_plan.steps.drain(..);
        for (index, fleet) in fleets.iter_mut().enumerate() {
            let view = FleetView {
                index,
                policy: &fleet.policy,
                supply: &fleet.supply,
                needed: fleet.outlook.needed,
                minimum: fleet.outlook.minimum,
                ceiling: fleet.outlook.demand.instances(&fleet.policy),
                need: if self.planner.work(index) < fleet.outlook.needed {
                    NeedCause::Minimum
                } else {
                    NeedCause::Demand
                },
                hold: fleet.startup.as_ref(),
            };
            let planned = plan.steps.len();
            plan.steps
                .extend(orphans.by_ref().take(self.census[index].orphans));
            self.reconcile_fleet(&pass, &view, planned, plan);
        }
        drop(orphans);
        self.orphan_plan = orphan_plan;
        self.observations.finish_pass();
    }

    fn charge_running(&mut self, fleets: &mut [FleetPass], hosted: &HostedSnapshot) {
        let snapshot = hosted.snapshot();
        self.running_reservations.clear();
        self.running_reservations
            .resize(snapshot.workers.len(), crate::Demand::default());
        for execution in &snapshot.executing {
            if let Some(reservations) = self.running_reservations.get_mut(execution.worker) {
                reservations.add_queued(execution.resources);
            }
        }
        for (worker_index, worker) in snapshot.workers.iter().enumerate() {
            if let Some((index, fleet)) = fleets
                .iter_mut()
                .enumerate()
                .find(|(_, f)| f.policy.name == worker.fleet)
            {
                let counts = &mut fleet.outlook.workers;
                let count = match Activity::from(worker) {
                    Activity::Busy => &mut counts.busy,
                    Activity::Idle => &mut counts.idle,
                    Activity::Draining => &mut counts.draining,
                };
                *count = count.saturating_add(1);
                counts.running = counts.running.saturating_add(worker.running_actions);
                let owned = worker
                    .id
                    .instance_name()
                    .is_some_and(|id| hosted.is_cordoned(index, id));
                let replacing = worker
                    .id
                    .instance_name()
                    .is_some_and(|id| hosted.is_replacing(index, id));
                if replacing || (!worker.draining && !owned && !worker.placement.standby) {
                    fleet.outlook.demand.add_running(worker.running_actions);
                    let known = self.running_reservations[worker_index];
                    let mut resources = known.resources();
                    if known.actions() < u64::from(worker.running_actions) {
                        let cpu = u64::from(fleet.policy.vcpus_per_instance.get())
                            .saturating_mul(gang_types::property::MILLICORES_PER_CORE);
                        resources.cpu_millicores = resources.cpu_millicores.max(cpu);
                        resources.memory =
                            resources.memory.max(fleet.policy.memory_per_instance.get());
                        resources.disk = resources.disk.max(fleet.policy.disk_per_instance.get());
                    }
                    let physical_cpu = u64::from(fleet.policy.vcpus_per_instance.get())
                        .saturating_mul(gang_types::property::MILLICORES_PER_CORE);
                    resources.cpu_millicores = resources.cpu_millicores.min(physical_cpu);
                    fleet.outlook.demand.add_running_resources(resources);
                }
            }
        }
    }

    /// Counts an instance of the fleet at `fleet` that ended without a worker ever registering on
    /// it, as a provider-side removal saw it. The next pass settles it with the others. An
    /// instance reported twice, here and by the orphan rule, is one attempt and one strike.
    pub fn failed_start(&mut self, fleet: usize, start: FailedStart) {
        if self.launched_this_term(start.launched_at) {
            self.startup.failed(fleet, start);
        }
    }

    /// Forgets a failed termination so the next good pass may retry it.
    pub fn forget_order(&mut self, fleet: usize, instance: &InstanceId) {
        self.observations.forget_order(fleet, instance);
    }

    /// Stops trying to resume a drain whose cancellation was definitively refused.
    pub fn refuse_cancel(&mut self, worker: &gang_types::WorkerId) {
        self.observations.refuse_cancel(worker);
    }

    fn classify_all(&mut self, fleets: &mut [FleetPass], pass: &Pass<'_>, plan: &mut Plan) {
        plan.steps.clear();
        for (index, fleet) in fleets.iter_mut().enumerate() {
            fleet.outlook.minimum = fleet.policy.instances.min_at(pass.wall);
            let view = FleetView {
                index,
                policy: &fleet.policy,
                supply: &fleet.supply,
                needed: 0,
                minimum: 0,
                ceiling: 0,
                need: NeedCause::Demand,
                hold: None,
            };
            let candidates = self.candidates.len();
            let draining = self.draining.len();
            let serving = self.serving.len();
            let orphans = plan.steps.len();
            let mut census = Census::default();
            self.startup.target(index, &fleet.supply.target_generation);
            for (position, instance) in fleet.supply.instances.iter().enumerate() {
                let protected = fleet.handover_protected.binary_search(&instance.id).is_ok()
                    && pass
                        .hosted
                        .workers_on(&fleet.policy.name, &instance.id)
                        .next()
                        .is_none();
                if instance.lifecycle == InstanceLifecycle::Terminating && !protected {
                    continue;
                }
                census.live = census.live.saturating_add(1);
                let class = if protected {
                    census.handover_retained = census.handover_retained.saturating_add(1);
                    fleet.past_boot_grace[position] = false;
                    Standing::Retained
                } else {
                    self.classify_instance(
                        pass,
                        &view,
                        (position, instance),
                        (&mut fleet.past_boot_grace, &mut fleet.outlook.workers),
                        &mut census,
                        plan,
                    )
                };
                match class {
                    Standing::Usable => {
                        census.usable = census.usable.saturating_add(1);
                        self.capacities[index].instances.push(position);
                        if instance.release_first {
                            census.release_first = census.release_first.saturating_add(1);
                        }
                    }
                    Standing::Transient => census.transient = census.transient.saturating_add(1),
                    Standing::Retained | Standing::Ordered => {}
                }
            }
            fleet.startup =
                self.startup
                    .settle(index, fleet.policy.boot_grace, (pass.now, pass.wall));
            let unborn = fleet.supply.desired.saturating_sub(census.live);
            let capacity = &mut self.capacities[index];
            capacity.live = census.live;
            capacity.standing = census.usable.saturating_add(unborn);
            capacity.reliable = if fleet.supply_blocked() {
                census.usable
            } else {
                capacity.standing
            };
            let workers = &pass.hosted.snapshot().workers;
            self.draining[draining..].sort_unstable_by(|a, b| {
                b.running
                    .cmp(&a.running)
                    .then_with(|| a.release_first.cmp(&b.release_first))
                    .then_with(|| workers[a.worker].id.cmp(&workers[b.worker].id))
            });
            capacity.resumable.extend(
                self.draining[draining..]
                    .iter()
                    .filter(|drain| drain.kind == DrainKind::Surplus)
                    .map(|drain| drain.instance),
            );
            self.census[index] = FleetCensus {
                census,
                candidates: candidates..self.candidates.len(),
                draining: draining..self.draining.len(),
                serving: serving..self.serving.len(),
                orphans: plan.steps.len() - orphans,
            };
            self.readiness[index] = self.observations.readiness(index);
        }
    }

    fn hosted(
        &mut self,
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        instance: &FleetInstance,
    ) -> Hosted {
        let workers = &pass.hosted.snapshot().workers;
        let mut hosted = Hosted::default();
        for index in pass.hosted.workers_on(&view.policy.name, &instance.id) {
            let seen = self.observations.observe_worker(&workers[index], pass.now);
            hosted.add(index, seen, workers);
            hosted.rootfs = match (hosted.rootfs, &workers[index].environment) {
                (Rootfs::Current, _) => Rootfs::Current,
                (_, Some(reported)) if *reported == view.policy.action_environment => {
                    Rootfs::Current
                }
                (_, Some(_)) | (Rootfs::Stale, None) => Rootfs::Stale,
                (_, None) => Rootfs::Unreported,
            };
        }
        hosted
    }

    fn classify_instance(
        &mut self,
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        entry: (usize, &FleetInstance),
        outlook: (&mut [bool], &mut WorkerCounts),
        census: &mut Census,
        plan: &mut Plan,
    ) -> Standing {
        let (position, instance) = entry;
        let (past_boot_grace, counts) = outlook;
        let hosted = self.hosted(pass, view, instance);
        let owned = pass.hosted.is_cordoned(view.index, instance.id.as_str());
        let replacing = pass.hosted.is_replacing(view.index, instance.id.as_str());
        if owned {
            self.observations.observe_cordon(view.index, &instance.id);
        }
        let unserved =
            hosted.worker.is_none() && instance.lifecycle == InstanceLifecycle::InService;
        if unserved {
            counts.unconnected = counts.unconnected.saturating_add(1);
        }
        let seen = self
            .observations
            .observe_instance(view.index, &instance.id, unserved, pass.now);
        let draining_since = self.observations.observe_drain(
            view.index,
            &instance.id,
            owned || replacing || hosted.draining_since.is_some(),
            pass.now,
        );
        let launched_for = pass.wall.saturating_duration_since(instance.launched_at);
        self.observe_registration(view.index, instance, hosted.worker.is_some(), launched_for);
        if hosted.worker.is_none() {
            census.unhosted = census.unhosted.saturating_add(1);
        }
        let past_grace = unserved
            && launched_for >= view.policy.boot_grace
            && seen.unserved_since.is_some_and(|since| {
                pass.now.saturating_duration_since(since) >= view.policy.boot_grace
            });
        past_boot_grace[position] = past_grace;
        if seen
            .ordered_at
            .is_some_and(|at| pass.now.saturating_duration_since(at) < view.policy.boot_grace)
        {
            return Standing::Ordered;
        }
        if replacing {
            census.replacing = census.replacing.saturating_add(1);
        }
        if !owned
            && !replacing
            && !hosted.serving
            && let Some(worker) = hosted.standby
        {
            self.serving.push(Serving {
                worker,
                instance: position,
                running: 0,
                release_first: instance.release_first,
                rollout_ready: instance.lifecycle == InstanceLifecycle::InService,
                standby: true,
                instance_bound: pass.hosted.snapshot().workers[worker]
                    .placement
                    .instance_bound,
                rootfs: hosted.rootfs,
            });
            return Standing::Retained;
        }
        if owned || hosted.draining_since.is_some() {
            census.busy_cordons = census.busy_cordons.saturating_add(1);
        }
        if owned && hosted.worker.is_none() {
            census.unconnected_cordon = true;
        }
        let Some(worker) = hosted.worker else {
            if !past_grace {
                return if replacing {
                    Standing::Retained
                } else if owned {
                    Standing::Transient
                } else {
                    Standing::Usable
                };
            }
            self.note_failed_start(view.index, instance);
            let cause = TerminationCause::Orphan;
            self.terminate(pass, view, &instance.id, cause, false, plan);
            return Standing::Ordered;
        };
        if owned || replacing || !hosted.serving {
            return self.classify_drain(
                pass,
                view,
                entry,
                hosted,
                (worker, owned, replacing, draining_since.unwrap_or(pass.now)),
            );
        }
        self.record_serving(pass, view, entry, hosted, worker, census);
        Standing::Usable
    }

    /// Records the first worker connection of an instance: its readiness sample, and the
    /// registration that ends a fleet's startup strikes.
    fn observe_registration(
        &mut self,
        fleet: usize,
        instance: &FleetInstance,
        connected: bool,
        launched_for: Duration,
    ) {
        if !connected {
            return;
        }
        let sample = self
            .first_wall
            .filter(|first| instance.launched_at >= *first)
            .map(|_| launched_for);
        self.observations
            .observe_connection(fleet, &instance.id, sample);
        self.startup.served(fleet, instance.generation);
    }

    /// Counts an orphan as a failed start unless a worker ever registered on it. One the
    /// provisioner's own removal for never registering reports as well is the same attempt.
    fn note_failed_start(&mut self, fleet: usize, instance: &FleetInstance) {
        if !self.observations.weigh_failed_start(fleet, &instance.id) {
            return;
        }
        self.failed_start(
            fleet,
            FailedStart {
                instance: instance.id.clone(),
                instance_type: None,
                launched_at: instance.launched_at,
                generation: instance.generation,
                cause: StartupCause::Orphan,
            },
        );
    }

    /// Whether an instance launched at `launched_at` started under this term's observation.
    fn launched_this_term(&self, launched_at: Timestamp) -> bool {
        self.first_wall.is_some_and(|first| launched_at >= first)
    }

    fn record_serving(
        &mut self,
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        (position, instance): (usize, &FleetInstance),
        hosted: Hosted,
        worker: usize,
        census: &mut Census,
    ) {
        census.serving = census.serving.saturating_add(1);
        self.serving.push(Serving {
            worker,
            instance: position,
            running: hosted.running,
            release_first: instance.release_first,
            rollout_ready: hosted.rollout_ready
                && instance.lifecycle == InstanceLifecycle::InService,
            standby: false,
            instance_bound: pass.hosted.snapshot().workers[worker]
                .placement
                .instance_bound,
            rootfs: hosted.rootfs,
        });
        if !hosted.busy
            && hosted.running == 0
            && let Some(since) = hosted.idle_since
            && pass.now.saturating_duration_since(since) >= view.policy.idle_timeout
        {
            self.candidates.push(Candidate {
                since,
                worker,
                instance: position,
                release_first: instance.release_first,
                stale: hosted.rootfs == Rootfs::Stale,
            });
        }
    }

    fn classify_drain(
        &mut self,
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        (position, instance): (usize, &FleetInstance),
        hosted: Hosted,
        (worker, owned, replacing, since): (usize, bool, bool, Tick),
    ) -> Standing {
        let workers = &pass.hosted.snapshot().workers;
        let target = self
            .observations
            .victim(view.index, &instance.id)
            .and_then(|victim| {
                pass.hosted
                    .workers_on(&view.policy.name, &instance.id)
                    .find(|&index| workers[index].id == *victim)
            })
            .unwrap_or(worker);
        let kind = if replacing || (owned && version_skew(view.supply, instance)) {
            DrainKind::Replacement
        } else if !self.observations.can_resume(&workers[target].id) {
            DrainKind::Irreversible
        } else if owned && self.pinned[view.index] && hosted.rootfs == Rootfs::Stale {
            DrainKind::Rootfs
        } else if owned {
            DrainKind::Surplus
        } else {
            DrainKind::Worker
        };
        if kind == DrainKind::Worker
            && pass.now.saturating_duration_since(since) < view.policy.boot_grace
        {
            return Standing::Transient;
        }
        let end = if !hosted.serving && hosted.running == 0 {
            Some(TerminationCause::DrainFinished)
        } else if !hosted.serving
            && kind != DrainKind::Replacement
            && pass.now.saturating_duration_since(since) >= view.policy.max_drain_wait
        {
            Some(TerminationCause::MaxDrainWait)
        } else {
            None
        };
        self.draining.push(Draining {
            worker: target,
            instance: position,
            running: hosted.running,
            end,
            release_first: instance.release_first,
            kind,
            resumed: false,
        });
        Standing::Retained
    }

    fn reconcile_fleet(
        &mut self,
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        planned: usize,
        plan: &mut Plan,
    ) {
        let index = view.index;
        let census = self.census[index].census;
        let unborn = view.supply.desired.saturating_sub(census.live);
        let usable = self.capacities[index].reliable;
        let resumed = self.resume_drains(pass, view, plan);
        let terminated: u32 = plan.steps[planned..]
            .iter()
            .filter(|s| matches!(s.action, Action::Terminate { .. }))
            .count()
            .saturating_into();
        let from = if view.supply.requested.is_some() {
            view.supply.desired
        } else {
            view.supply.desired.saturating_sub(terminated)
        };
        let to = self.purchase_target_after_drains(pass, view, planned, from, plan);
        let to = to.max(
            from.saturating_add(self.pinned_deficit(view))
                .min(view.policy.instances.max().get()),
        );
        let to = to.min(Self::purchase_ceiling(view, census, from));
        if view.supply.abandoned > 0 && resumed == 0 {
            plan.steps.push(PlanStep {
                fleet: index,
                action: Action::Withdraw {
                    from: from.saturating_add(view.supply.abandoned),
                    to: from,
                },
            });
        }
        if to > from {
            plan.steps.push(PlanStep {
                fleet: index,
                action: Action::ScaleOut {
                    from,
                    to,
                    need: view.need,
                    summary: self.planner.scale_decision(index),
                },
            });
            self.observations.reset_dwell(index);
            return;
        }
        if resumed > 0 {
            self.observations.reset_dwell(index);
            return;
        }
        if self.retire_idle_off_rootfs(pass, view, plan) {
            self.observations.reset_dwell(index);
            return;
        }
        let mut rollout_surge = 0;
        if pass.demand_settled {
            match self.roll_generation(pass, view, plan) {
                Rolled::Acted => {
                    self.observations.reset_dwell(index);
                    return;
                }
                Rolled::Surging(surge) => rollout_surge = surge,
                Rolled::Idle => {}
            }
        }
        let usable = usable.saturating_add(resumed);
        // The surge the rollout still wants is not surplus while the provider refuses it: it
        // stays requested, and the provider keeps trying, instead of being withdrawn and bought
        // again on the next pass.
        let unborn = unborn.saturating_sub(rollout_surge);
        let withdrawn = if view.supply_blocked() {
            unborn.min(usable.saturating_add(unborn).saturating_sub(view.needed))
        } else {
            0
        };
        if withdrawn > 0 {
            plan.steps.push(PlanStep {
                fleet: index,
                action: Action::Withdraw {
                    from,
                    to: from.saturating_sub(withdrawn),
                },
            });
        }
        let before_drains = plan.steps.len();
        if pass.demand_settled {
            self.start_idle_drains(
                pass,
                view,
                usable.saturating_sub(view.needed),
                census.release_first,
                plan,
            );
        }
        let other_change = terminated > 0
            || withdrawn > 0
            || view.supply.abandoned > 0
            || plan.steps.len() > before_drains;
        if other_change || !pass.demand_settled {
            self.observations.reset_dwell(index);
            return;
        }
        self.cordon(pass, view, plan);
    }

    /// The most the fleet's requested capacity may rise to this pass: its demand, unless a hold
    /// on the fleet allows only a probe, or nothing.
    fn purchase_ceiling(view: &FleetView<'_>, census: Census, from: u32) -> u32 {
        let unborn = view.supply.desired.saturating_sub(census.live);
        startup::ceiling(view.hold, from, census.unhosted.saturating_add(unborn))
    }

    /// How many more instances the queued work pinned to the fleet's rootfs needs because the
    /// supply the demand rules count cannot run it: the instances a connected worker shows to run
    /// another rootfs, or none, that the pinned demand is not already covered without.
    ///
    /// Those instances still serve work pinned to their own rootfs, so the demand rules count them
    /// as supply; this is the only purchase the pin adds. Instances that run the rootfs or will
    /// once they boot need nothing here, so work is bought for at the bounded pace the demand
    /// rules set.
    fn pinned_deficit(&self, view: &FleetView<'_>) -> u32 {
        let census = &self.census[view.index];
        let other: u32 = self.serving[census.serving.clone()]
            .iter()
            .filter(|worker| {
                !worker.standby && matches!(worker.rootfs, Rootfs::Stale | Rootfs::Unreported)
            })
            .count()
            .saturating_into();
        let covered = view.supply.desired.saturating_sub(other);
        self.pinned_demand[view.index]
            .instances(view.policy)
            .saturating_sub(covered)
            .min(other)
    }

    /// Drains idle workers on another rootfs than the fleet's while work pinned to the fleet's
    /// rootfs lacks supply. At the instance cap that is a swap, not a surge: the drained
    /// instance ends, then the fleet launches the current rootfs in its place, so it needs no
    /// rollout budget (`max_cordons` may be zero). Busy workers are replaced by the rollout.
    fn retire_idle_off_rootfs(
        &mut self,
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        plan: &mut Plan,
    ) -> bool {
        let deficit: usize = self.pinned_deficit(view).saturating_into();
        let workers = &pass.hosted.snapshot().workers;
        let mut started = false;
        for worker in self.serving[self.census[view.index].serving.clone()]
            .iter()
            .filter(|worker| {
                worker.rootfs == Rootfs::Stale && !worker.standby && worker.running == 0
            })
            .take(deficit)
        {
            plan.steps.push(PlanStep {
                fleet: view.index,
                action: Action::StartDrain {
                    worker: workers[worker.worker].id.clone(),
                    reason: DrainReason::VersionSkew,
                    summary: None,
                },
            });
            started = true;
        }
        started
    }

    fn roll_generation(
        &mut self,
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        plan: &mut Plan,
    ) -> Rolled {
        let budget = u32::from(self.scaling.max_cordons);
        if budget == 0 {
            return Rolled::Idle;
        }
        let index = view.index;
        let census = self.census[index].census;
        let range = self.census[index].serving.clone();
        let (active_current, active_stale, standby_current, standby_stale, active_bound) =
            Self::rollout_counts(view, &self.serving[range.clone()]);
        let awaiting_replacement = Self::pending_rollout(pass, view)
            || (view.supply.desired > census.live && !view.supply_blocked());
        let retiring: u32 = view
            .supply
            .instances
            .iter()
            .filter(|instance| {
                instance.lifecycle == InstanceLifecycle::Terminating
                    && pass.hosted.is_replacing(view.index, instance.id.as_str())
            })
            .count()
            .saturating_into();
        let available = budget.saturating_sub(census.busy_cordons.saturating_add(retiring));
        if available == 0 {
            return Rolled::acted(awaiting_replacement);
        }
        if let Some(standby) =
            standby_stale.filter(|standby| standby.instance_bound == Some(true) || !active_bound)
        {
            plan.steps.push(PlanStep {
                fleet: view.index,
                action: Action::ReplaceInstance(view.supply.instances[standby.instance].id.clone()),
            });
            return Rolled::Acted;
        }
        if active_stale == 0 {
            if census.replacing == 0
                && Self::withdraw_surplus_surge(pass, view, &self.serving[range], plan)
            {
                return Rolled::Acted;
            }
            return Rolled::acted(census.replacing > 0 && awaiting_replacement);
        }
        let max = view.policy.instances.max().get();
        let target = view.needed.max(view.ceiling).max(self.planner.work(index));
        let active = active_current
            .saturating_add(active_stale)
            .saturating_add(standby_current);
        let surplus = if active_current.saturating_add(standby_current) == 0 {
            active.saturating_sub(max.max(target))
        } else {
            active.saturating_sub(target)
        };
        let replacements = available.min(surplus).min(active_stale);
        if replacements > 0 {
            Self::rollout_drains(
                pass,
                view,
                &mut self.serving[range],
                replacements.saturating_into(),
                surplus.saturating_sub(standby_current).saturating_into(),
                plan,
            );
            return Rolled::Acted;
        }
        if awaiting_replacement {
            return Rolled::Acted;
        }
        let uncertain = view.supply.instances.iter().any(|instance| {
            instance.lifecycle != InstanceLifecycle::Terminating
                && instance.generation == InstanceGeneration::Unknown
        });
        if uncertain || census.transient > 0 || view.hold.is_some() {
            return Rolled::Idle;
        }
        let physical: u32 = view.supply.instances.len().saturating_into();
        let surge_to = physical
            .saturating_add(available.min(active_stale))
            .min(max.saturating_add(budget));
        if view.supply_blocked() {
            return Rolled::Surging(surge_to.saturating_sub(physical));
        }
        let to = surge_to.min(Self::purchase_ceiling(view, census, view.supply.desired));
        if to <= view.supply.desired || to <= physical {
            if standby_stale.is_some() && active_bound {
                Self::rollout_drains(pass, view, &mut self.serving[range], 1, 1, plan);
                return Rolled::Acted;
            }
            return Rolled::Idle;
        }
        plan.steps.push(PlanStep {
            fleet: index,
            action: Action::ScaleOut {
                from: view.supply.desired,
                to,
                need: NeedCause::VersionSkew,
                summary: self.planner.scale_decision(index),
            },
        });
        Rolled::Acted
    }

    fn withdraw_surplus_surge(
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        serving: &[Serving],
        plan: &mut Plan,
    ) -> bool {
        let cap = view.policy.instances.max().get();
        let desired = view.supply.desired;
        if desired <= cap
            || view.supply.target_generation.is_none()
            || view
                .supply
                .instances
                .iter()
                .any(|member| member.generation != InstanceGeneration::Current)
        {
            return false;
        }
        let live: u32 = view.supply.instances.len().saturating_into();
        let action = if desired > live.max(cap) {
            Action::Withdraw {
                from: desired,
                to: live.max(cap),
            }
        } else if let Some(standby) = serving
            .iter()
            .find(|worker| worker.standby && worker.rollout_ready)
        {
            Action::StartDrain {
                worker: pass.hosted.snapshot().workers[standby.worker].id.clone(),
                reason: DrainReason::VersionSkew,
                summary: None,
            }
        } else {
            return false;
        };
        plan.steps.push(PlanStep {
            fleet: view.index,
            action,
        });
        true
    }

    fn rollout_counts(
        view: &FleetView<'_>,
        serving: &[Serving],
    ) -> (u32, u32, u32, Option<Serving>, bool) {
        let mut active_current = 0u32;
        let mut active_stale = 0u32;
        let mut standby_current = 0u32;
        let mut standby_stale: Option<Serving> = None;
        let mut active_bound = false;
        for worker in serving.iter().filter(|worker| worker.rollout_ready) {
            match view.supply.instances[worker.instance].generation {
                InstanceGeneration::Current if worker.standby => standby_current += 1,
                InstanceGeneration::Current => active_current += 1,
                InstanceGeneration::Stale if worker.standby => {
                    if standby_stale.is_none_or(|current| {
                        worker.instance_bound == Some(true) && current.instance_bound != Some(true)
                    }) {
                        standby_stale = Some(*worker);
                    }
                }
                InstanceGeneration::Stale => {
                    active_stale += 1;
                    active_bound |= worker.instance_bound == Some(true);
                }
                InstanceGeneration::Unknown => {}
            }
        }
        (
            active_current,
            active_stale,
            standby_current,
            standby_stale,
            active_bound,
        )
    }

    fn rollout_drains(
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        serving: &mut [Serving],
        count: usize,
        without_swap: usize,
        plan: &mut Plan,
    ) {
        let victim = |worker: &Serving| {
            let instance = &view.supply.instances[worker.instance];
            !worker.standby
                && worker.rollout_ready
                && instance.generation == InstanceGeneration::Stale
        };
        serving.sort_unstable_by_key(|worker| {
            let instance = &view.supply.instances[worker.instance];
            (
                !victim(worker),
                worker.instance_bound != Some(true),
                worker.running,
                std::cmp::Reverse(instance.launched_at),
                &instance.id,
            )
        });
        let mut standby = serving.iter().filter(|worker| {
            worker.standby
                && worker.rollout_ready
                && view.supply.instances[worker.instance].generation == InstanceGeneration::Current
        });
        for (index, worker) in serving.iter().take(count).enumerate() {
            let instance = view.supply.instances[worker.instance].id.clone();
            let action = if index < without_swap {
                Action::ReplaceInstance(instance)
            } else {
                let Some(successor) = standby.next() else {
                    break;
                };
                let workers = &pass.hosted.snapshot().workers;
                Action::SwapInstance {
                    instance,
                    standby: workers[successor.worker].id.clone(),
                }
            };
            plan.steps.push(PlanStep {
                fleet: view.index,
                action,
            });
        }
    }

    fn pending_rollout(pass: &Pass<'_>, view: &FleetView<'_>) -> bool {
        view.supply.instances.iter().any(|instance| {
            instance.generation != InstanceGeneration::Unknown
                && instance.lifecycle != InstanceLifecycle::Terminating
                && !pass.hosted.is_cordoned(view.index, instance.id.as_str())
                && (instance.lifecycle == InstanceLifecycle::Pending
                    || !pass
                        .hosted
                        .workers_on(&view.policy.name, &instance.id)
                        .any(|worker| {
                            let worker = &pass.hosted.snapshot().workers[worker];
                            rollout_ready(worker)
                                || (instance.generation == InstanceGeneration::Stale
                                    && worker.draining)
                        }))
        })
    }

    fn purchase_target_after_drains(
        &self,
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        planned: usize,
        from: u32,
        plan: &Plan,
    ) -> u32 {
        let census = &self.census[view.index].census;
        let retaining: u32 = self.draining[self.census[view.index].draining.clone()]
            .iter()
            .filter(|d| {
                d.kind != DrainKind::Replacement && !d.resumed && d.end.is_none() && d.running > 0
            })
            .count()
            .saturating_into();
        let max = view.policy.instances.max().get();
        let terminated_replacing: u32 = plan.steps[planned..]
            .iter()
            .filter(|step| match &step.action {
                Action::Terminate { instance, .. } => {
                    pass.hosted.is_replacing(view.index, instance.as_str())
                }
                _ => false,
            })
            .count()
            .saturating_into();
        let to = purchase_target(
            view.needed,
            retaining.saturating_add(census.handover_retained),
            max,
        )
        .saturating_add(
            census
                .replacing
                .saturating_sub(terminated_replacing)
                .min(u32::from(self.scaling.max_cordons).max(1)),
        );
        if census.handover_retained > 0 {
            to.min(from.saturating_add(max.saturating_sub(census.live)))
        } else {
            to
        }
    }

    fn resume_drains(&mut self, pass: &Pass<'_>, view: &FleetView<'_>, plan: &mut Plan) -> u32 {
        let index = view.index;
        let census = self.census[index].census;
        let workers = &pass.hosted.snapshot().workers;
        let range = self.census[index].draining.clone();
        let mut remaining_rescues = view.needed.saturating_sub(
            self.capacities[index]
                .reliable
                .saturating_add(census.transient),
        );
        let mut resumed = 0u32;
        let mut extra = CapacityVector::default();
        for position in range.clone() {
            let drain = self.draining[position];
            if drain.kind != DrainKind::Surplus {
                continue;
            }
            let ordinary = remaining_rescues > 0;
            let waterline = drain.running > 0 && self.planner.needs_resume(index, extra);
            if !ordinary && !waterline {
                continue;
            }
            self.draining[position].resumed = true;
            resumed = resumed.saturating_add(1);
            remaining_rescues = remaining_rescues.saturating_sub(1);
            if let Some(instance) = self.planner.instance_view(index, drain.instance) {
                extra += instance.resume_cap.sub_floor(instance.cap);
            }
            plan.steps.push(PlanStep {
                fleet: index,
                action: Action::CancelDrain(workers[drain.worker].id.clone(), view.need),
            });
        }
        for position in range {
            let drain = self.draining[position];
            if drain.resumed {
                continue;
            }
            let instance = &view.supply.instances[drain.instance].id;
            if let Some(cause) = drain.end {
                self.terminate(
                    pass,
                    view,
                    instance,
                    cause,
                    drain.kind == DrainKind::Irreversible,
                    plan,
                );
            } else if drain.kind != DrainKind::Worker {
                for worker in pass.hosted.workers_on(&view.policy.name, instance) {
                    if !workers[worker].draining {
                        let id = &workers[worker].id;
                        let cached = self.repair_workers.iter().position(|worker| worker == id);
                        let worker = cached.map_or_else(
                            || id.clone(),
                            |position| self.repair_workers.swap_remove(position),
                        );
                        plan.steps.push(PlanStep {
                            fleet: index,
                            action: Action::ReinforceDrain(worker),
                        });
                    }
                }
            }
        }
        resumed
    }

    fn terminate(
        &mut self,
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        instance: &InstanceId,
        cause: TerminationCause,
        irreversible: bool,
        plan: &mut Plan,
    ) {
        let stale_drain = cause == TerminationCause::DrainFinished
            && pass.hosted.is_cordoned(view.index, instance.as_str())
            && view
                .supply
                .instances
                .iter()
                .any(|member| member.id == *instance && version_skew(view.supply, member));
        let replacing = stale_drain || pass.hosted.is_replacing(view.index, instance.as_str());
        let target = view
            .needed
            .max(view.ceiling)
            .max(self.planner.work(view.index));
        let surplus = view
            .supply
            .desired
            .saturating_sub(target.min(view.policy.instances.max().get()));
        let withdrawals: u32 = plan
            .steps
            .iter()
            .filter(|step| {
                step.fleet == view.index
                    && matches!(
                        step.action,
                        Action::Terminate {
                            mode: TerminationMode::ScaleIn,
                            ..
                        }
                    )
            })
            .count()
            .saturating_into();
        // A drain that must be replaced is replaced only while the request is no larger than what
        // the fleet needs; above it the machine that replaced this one is already bought, and the
        // request is lowered with the machine instead of buying a third.
        let still_needed = surplus <= withdrawals;
        plan.steps.push(PlanStep {
            fleet: view.index,
            action: Action::Terminate {
                instance: instance.clone(),
                cause,
                mode: if (replacing || irreversible) && still_needed {
                    TerminationMode::Replace
                } else {
                    TerminationMode::ScaleIn
                },
            },
        });
        self.observations
            .order_termination(view.index, instance, pass.now);
        self.observations.reset_dwell(view.index);
    }

    fn start_idle_drains(
        &mut self,
        pass: &Pass<'_>,
        view: &FleetView<'_>,
        surplus: u32,
        release_first_capacity: u32,
        plan: &mut Plan,
    ) {
        let surplus: usize = surplus.saturating_into();
        let release_first_capacity: usize = release_first_capacity.saturating_into();
        let workers = &pass.hosted.snapshot().workers;
        let candidates = &mut self.candidates[self.census[view.index].candidates.clone()];
        candidates.sort_unstable_by(|a, b| {
            b.stale
                .cmp(&a.stale)
                .then_with(|| b.release_first.cmp(&a.release_first))
                .then_with(|| a.since.cmp(&b.since))
                .then_with(|| workers[a.worker].id.cmp(&workers[b.worker].id))
        });
        let release_len = candidates.partition_point(|c| c.release_first);
        let first = surplus.min(release_len);
        let rest = surplus
            .saturating_sub(release_first_capacity)
            .min(candidates.len() - release_len);
        for candidate in candidates[..first]
            .iter()
            .chain(&candidates[release_len..release_len + rest])
        {
            let worker = &workers[candidate.worker].id;
            self.observations.remember_victim(
                view.index,
                &view.supply.instances[candidate.instance].id,
                worker,
            );
            plan.steps.push(PlanStep {
                fleet: view.index,
                action: Action::StartDrain {
                    worker: worker.clone(),
                    reason: DrainReason::IdleTimeout,
                    summary: None,
                },
            });
        }
    }

    fn cordon(&mut self, pass: &Pass<'_>, view: &FleetView<'_>, plan: &mut Plan) {
        let index = view.index;
        let census = self.census[index].census;
        let remaining = census.serving.saturating_sub(1);
        let unborn = view.supply.desired.saturating_sub(census.live);
        if census.serving == 0
            || self.capacities[index].reliable != census.serving
            || unborn != 0
            || census.transient > 0
            || census.unconnected_cordon
            || census.busy_cordons >= u32::from(self.scaling.max_cordons)
            || view.minimum > remaining
            || view.ceiling > remaining
            || self.planner.work(index) > remaining
        {
            self.observations.reset_dwell(index);
            return;
        }
        let workers = &pass.hosted.snapshot().workers;
        let mut victim: Option<(Serving, crate::CordonDecision)> = None;
        for &candidate in &self.serving[self.census[index].serving.clone()] {
            let Some(summary) = self.planner.removal(index, candidate.instance) else {
                continue;
            };
            let replace = victim.as_ref().is_none_or(|(held, previous)| {
                if (candidate.rootfs == Rootfs::Stale) != (held.rootfs == Rootfs::Stale) {
                    return candidate.rootfs == Rootfs::Stale;
                }
                victim_order(
                    (
                        summary.empty_after,
                        candidate.release_first,
                        candidate.running,
                        &workers[candidate.worker].id,
                    ),
                    (
                        previous.empty_after,
                        held.release_first,
                        held.running,
                        &workers[held.worker].id,
                    ),
                )
                .is_lt()
            });
            if replace {
                victim = Some((candidate, summary));
            }
        }
        let Some((victim, mut summary)) = victim else {
            self.observations.reset_dwell(index);
            return;
        };
        summary.dwell = self.observations.dwell(index, pass.now);
        if summary.dwell < self.scaling.scale_in_dwell.get() {
            return;
        }
        let worker = &workers[victim.worker].id;
        self.observations.remember_victim(
            index,
            &view.supply.instances[victim.instance].id,
            worker,
        );
        plan.steps.push(PlanStep {
            fleet: index,
            action: Action::StartDrain {
                worker: worker.clone(),
                reason: DrainReason::Utilization,
                summary: Some(summary),
            },
        });
        self.observations.reset_dwell(index);
    }
}

fn version_skew(supply: &FleetSupply, instance: &FleetInstance) -> bool {
    supply.target_generation.is_some() && instance.generation == InstanceGeneration::Stale
}

fn purchase_target(needed: u32, retaining: u32, maximum: u32) -> u32 {
    needed.saturating_add(retaining).min(maximum)
}

fn victim_order(
    (empty, release_first, running, worker): (Duration, bool, u32, &gang_types::WorkerId),
    (other_empty, other_release_first, other_running, other_worker): (
        Duration,
        bool,
        u32,
        &gang_types::WorkerId,
    ),
) -> std::cmp::Ordering {
    empty
        .cmp(&other_empty)
        .then_with(|| other_release_first.cmp(&release_first))
        .then_with(|| running.cmp(&other_running))
        .then_with(|| worker.cmp(other_worker))
}

/// Refreshes each fleet's instance capacities from the snapshot's observations and resizes its
/// instances whenever its [`InstanceCapacities::sizing`] changes.
fn observe_capacities(
    capacities: &mut [InstanceCapacities],
    fleets: &mut [FleetPass],
    observations: &[ObservedCapacity],
) {
    for (index, (capacities, fleet)) in capacities.iter_mut().zip(fleets.iter_mut()).enumerate() {
        let observed = observations
            .iter()
            .filter(|observation| observation.fleet == index)
            .map(|observation| (observation.instance_type.as_ref(), observation.capacity));
        if !capacities.refresh(observed) {
            continue;
        }
        let sizing = capacities.sizing();
        if let (Some(vcpus), Some(memory), Some(disk)) = (
            NonZeroU32::new(sizing.vcpus),
            NonZeroBytes::new(sizing.memory),
            NonZeroBytes::new(sizing.disk),
        ) {
            fleet.policy.vcpus_per_instance = vcpus;
            fleet.policy.memory_per_instance = memory;
            fleet.policy.disk_per_instance = disk;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gang_testkit::{TestResult, worker_id};

    fn fixture(
        minimum: u32,
        draining: bool,
        owned: bool,
    ) -> TestResult<(Reconciler, Vec<FleetPass>, HostedSnapshot)> {
        let mut policy = gang_testkit::fleet_policy("workers")?;
        policy.instances =
            gang_config::InstanceBounds::try_new(minimum, gang_types::nonzero_u32(4))?;
        policy.idle_timeout = Duration::from_hours(1);
        let scaling = Arc::new(ScalingConfig::default());
        let profiles = SourceProfiles::new(&scaling, gang_config::HistoryWindow::from_units(1));
        let reconciler = Reconciler::new(std::slice::from_ref(&policy), scaling, profiles);
        let instance = InstanceId::try_new("i-0abc123")?;
        let mut fleet = FleetPass::new(policy.clone());
        fleet.supply.desired = 1;
        fleet.supply.instances.push(FleetInstance {
            generation: gang_spi::InstanceGeneration::Unknown,
            id: instance.clone(),
            lifecycle: InstanceLifecycle::InService,
            launched_at: Timestamp::default(),
            release_first: false,
        });
        let mut snapshot = gang_spi::SchedulerSnapshot {
            workers: vec![WorkerState {
                placement: gang_spi::WorkerPlacement::default(),
                id: worker_id(instance.as_str())?,
                environment: Some(policy.action_environment.clone()),
                fleet: policy.name,
                running_actions: 0,
                max_inflight_actions: None,
                capacity: None,
                reserved: None,
                cache: None,
                paused: false,
                draining,
                current_build: true,
                last_seen: Timestamp::default(),
            }],
            ..gang_spi::SchedulerSnapshot::default()
        };
        if owned {
            snapshot.cordons.push(gang_spi::InstanceCordon {
                fleet: 0,
                instance: Arc::new(instance),
                replacing: None,
            });
        }
        let mut hosted = HostedSnapshot::default();
        hosted.replace(&mut snapshot);
        Ok((reconciler, vec![fleet], hosted))
    }

    fn time(seconds: u64) -> PassTime {
        PassTime {
            now: Tick::from_elapsed(Duration::from_secs(seconds)),
            wall: Timestamp::from_unix_millis(100_000 + seconds * 1_000),
        }
    }

    #[test]
    fn missing_running_metadata_occupies_one_worker_without_double_charging_known_work()
    -> TestResult {
        let (mut reconciler, mut fleets, mut hosted) = fixture(0, false, false)?;
        let mut snapshot = hosted.snapshot().clone();
        snapshot.workers[0].running_actions = 2;
        snapshot.executing.push(gang_spi::ExecutingDemand {
            source: None,
            candidates: gang_types::FleetSet::prefix(1)?,
            resources: gang_types::ActionResources {
                cpu_millicores: 1_000,
                ..Default::default()
            },
            worker: 0,
            started: Timestamp::default(),
            expected: None,
        });
        hosted.replace(&mut snapshot);
        reconciler.charge_running(&mut fleets, &hosted);
        let resources = fleets[0].outlook.demand.resources();
        assert_eq!(
            resources.cpu_millicores,
            u64::from(fleets[0].policy.vcpus_per_instance.get())
                * gang_types::property::MILLICORES_PER_CORE
        );
        assert_eq!(resources.memory, fleets[0].policy.memory_per_instance.get());
        assert_eq!(resources.disk, fleets[0].policy.disk_per_instance.get());
        assert_eq!(fleets[0].outlook.demand.actions(), 2);
        Ok(())
    }

    #[test]
    fn reclaimed_running_cpu_does_not_add_capacity_demand() -> TestResult {
        let (mut reconciler, mut fleets, mut hosted) = fixture(0, false, false)?;
        fleets[0].policy.vcpus_per_instance = gang_types::nonzero_u32(8);
        let mut snapshot = hosted.snapshot().clone();
        snapshot.workers[0].running_actions = 1;
        let physical = u64::from(fleets[0].policy.vcpus_per_instance.get())
            * gang_types::property::MILLICORES_PER_CORE;
        snapshot.executing.push(gang_spi::ExecutingDemand {
            source: None,
            candidates: gang_types::FleetSet::prefix(1)?,
            resources: gang_types::ActionResources {
                cpu_millicores: physical * 2,
                ..Default::default()
            },
            worker: 0,
            started: Timestamp::default(),
            expected: None,
        });
        hosted.replace(&mut snapshot);
        let mut plan = Plan::new();
        reconciler.reconcile(&mut fleets, &hosted, time(1), &mut plan);
        assert_eq!(
            fleets[0].outlook.demand.resources().cpu_millicores,
            physical
        );
        assert_eq!(fleets[0].outlook.needed, 1);
        Ok(())
    }

    fn observed_snapshot(
        observed: Vec<gang_spi::ObservedCapacity>,
        queued: Vec<gang_spi::QueuedDemand>,
    ) -> gang_spi::SchedulerSnapshot {
        gang_spi::SchedulerSnapshot {
            observed_capacity: observed,
            queued,
            ..gang_spi::SchedulerSnapshot::default()
        }
    }

    fn observed(
        fleet: usize,
        instance_type: Option<&str>,
        capacity: gang_types::Resources,
    ) -> TestResult<gang_spi::ObservedCapacity> {
        let instance_type = instance_type
            .map(gang_types::InstanceType::try_new)
            .transpose()?
            .map(Arc::new);
        Ok(gang_spi::ObservedCapacity {
            fleet,
            instance_type,
            capacity,
        })
    }

    #[test]
    fn observed_fleet_capacity_tracks_all_dimensions_and_retains_declared_types() -> TestResult {
        use gang_types::{ActionResources, FleetName, FleetSet, InstanceType, Resources};
        use gang_types::{Bytes, NonZeroBytes};

        const R7GD: &str = "r7gd.4xlarge";

        for dimension in 0..3 {
            let (_, mut fleets, mut hosted) = fixture(0, false, false)?;
            fleets[0].policy.vcpus_per_instance = gang_types::nonzero_u32(16);
            fleets[0].policy.memory_per_instance = NonZeroBytes::gib(63);
            fleets[0].policy.disk_per_instance = NonZeroBytes::gib(63);
            let mut other = fleets[0].policy.clone();
            other.name = FleetName::try_new("other")?;
            other.instance_types = Arc::from([InstanceType::try_new(R7GD)?]);
            fleets.push(FleetPass::new(other));
            let policies: Vec<_> = fleets.iter().map(|fleet| fleet.policy.clone()).collect();
            let scaling = Arc::new(ScalingConfig::default());
            let profiles = SourceProfiles::new(&scaling, gang_config::HistoryWindow::from_units(1));
            let mut reconciler = Reconciler::new(&policies, scaling, profiles);
            let mut plan = Plan::new();
            let lowered = Resources {
                vcpus: 8,
                memory: Bytes::mib(62_229),
                disk: Bytes::gib(60),
            };
            let configured = Resources {
                vcpus: 16,
                memory: Bytes::gib(63),
                disk: Bytes::gib(63),
            };
            let resources = match dimension {
                0 => ActionResources {
                    cpu_millicores: 16_000,
                    ..ActionResources::default()
                },
                1 => ActionResources {
                    memory: Bytes::gib(63),
                    ..ActionResources::default()
                },
                _ => ActionResources {
                    disk: Bytes::gib(63),
                    ..ActionResources::default()
                },
            };
            let mut snapshot = observed_snapshot(
                vec![observed(0, None, lowered)?, observed(9, None, lowered)?],
                vec![gang_spi::QueuedDemand {
                    environment: policies[0].action_environment.clone(),
                    source: None,
                    candidates: FleetSet::prefix(1)?,
                    resources,
                    queued_since: Timestamp::default(),
                    priority: 0,
                    expected: None,
                }],
            );
            let queued = snapshot.queued.clone();
            hosted.replace(&mut snapshot);
            reconciler.reconcile(&mut fleets, &hosted, time(0), &mut plan);
            let mut expected = policies[0].clone();
            expected.vcpus_per_instance = gang_types::nonzero_u32(lowered.vcpus);
            expected.memory_per_instance = NonZeroBytes::new(lowered.memory).unwrap();
            expected.disk_per_instance = NonZeroBytes::new(lowered.disk).unwrap();
            assert_eq!(fleets[0].policy, expected);
            assert_eq!(fleets[1].policy, policies[1]);
            assert_eq!(fleets[0].outlook.demand.instances(&fleets[0].policy), 2);
            assert_eq!(fleets[0].outlook.demand.instances(&policies[0]), 1);

            // A newer observation of the same type replaces the last one.
            let mut snapshot = observed_snapshot(
                vec![
                    observed(0, None, configured)?,
                    observed(1, Some(R7GD), lowered)?,
                ],
                queued.clone(),
            );
            hosted.replace(&mut snapshot);
            reconciler.reconcile(&mut fleets, &hosted, time(1), &mut plan);
            assert_eq!(fleets[0].policy, policies[0]);
            let mut other_expected = policies[1].clone();
            other_expected.vcpus_per_instance = gang_types::nonzero_u32(lowered.vcpus);
            other_expected.memory_per_instance = NonZeroBytes::new(lowered.memory).unwrap();
            other_expected.disk_per_instance = NonZeroBytes::new(lowered.disk).unwrap();
            assert_eq!(fleets[1].policy, other_expected);
            assert_eq!(fleets[0].outlook.demand.instances(&fleets[0].policy), 1);

            // A declared type outlives the snapshot rows; workers that report no type do not.
            let mut snapshot = observed_snapshot(vec![observed(0, None, lowered)?], queued);
            hosted.replace(&mut snapshot);
            reconciler.reconcile(&mut fleets, &hosted, time(2), &mut plan);
            assert_eq!(fleets[0].policy, expected);
            assert_eq!(fleets[1].policy, other_expected);

            // A snapshot without observations, as after a controller restart, keeps the declared
            // type and forgets the untyped workers.
            let mut snapshot = gang_spi::SchedulerSnapshot::default();
            hosted.replace(&mut snapshot);
            reconciler.reconcile(&mut fleets, &hosted, time(3), &mut plan);
            assert_eq!(fleets[0].policy, policies[0]);
            assert_eq!(fleets[1].policy, other_expected);
        }
        Ok(())
    }

    /// Instances implied by queued `memory` demand on a fleet that declares `instance_types`,
    /// whose configured memory estimate is `configured`, once `advertised` per-type memory is
    /// observed.
    fn instances_for_queued_memory(
        configured: gang_types::Bytes,
        instance_types: &[&str],
        advertised: &[(&str, gang_types::Bytes)],
        memory: gang_types::Bytes,
    ) -> TestResult<u32> {
        use gang_types::{ActionResources, FleetSet, InstanceType, Resources};

        let (_, mut fleets, mut hosted) = fixture(0, false, false)?;
        fleets[0].policy.vcpus_per_instance = gang_types::nonzero_u32(16);
        fleets[0].policy.memory_per_instance = NonZeroBytes::new(configured).unwrap();
        fleets[0].policy.disk_per_instance = NonZeroBytes::gib(500);
        fleets[0].policy.instances =
            gang_config::InstanceBounds::try_new(0, gang_types::nonzero_u32(8))?;
        fleets[0].policy.instance_types = instance_types
            .iter()
            .map(|name| InstanceType::try_new(*name))
            .collect::<Result<_, _>>()?;
        let policies = [fleets[0].policy.clone()];
        let scaling = Arc::new(ScalingConfig::default());
        let profiles = SourceProfiles::new(&scaling, gang_config::HistoryWindow::from_units(1));
        let mut reconciler = Reconciler::new(&policies, scaling, profiles);
        let mut rows = Vec::with_capacity(advertised.len());
        for &(instance_type, memory) in advertised {
            let capacity = Resources {
                vcpus: 16,
                memory,
                disk: gang_types::Bytes::gib(500),
            };
            rows.push(observed(0, Some(instance_type), capacity)?);
        }
        let mut snapshot = observed_snapshot(
            rows,
            vec![gang_spi::QueuedDemand {
                environment: policies[0].action_environment.clone(),
                source: None,
                candidates: FleetSet::prefix(1)?,
                resources: ActionResources {
                    memory,
                    ..ActionResources::default()
                },
                queued_since: Timestamp::default(),
                priority: 0,
                expected: None,
            }],
        );
        hosted.replace(&mut snapshot);
        reconciler.reconcile(&mut fleets, &hosted, time(0), &mut Plan::new());
        Ok(fleets[0].outlook.demand.instances(&fleets[0].policy))
    }

    /// The production demand: 68.29 GiB and 127.20 GiB of queued memory.
    const DEMAND_68_29: gang_types::Bytes = gang_types::Bytes::mib(69_929);
    const DEMAND_127_20: gang_types::Bytes = gang_types::Bytes::mib(130_253);

    #[test]
    fn homogeneous_fleet_sizes_by_advertised_capacity_above_estimate() -> TestResult {
        use gang_types::Bytes;

        let advertised = [("r7gd.4xlarge", Bytes::mib(125_460))]; // 122.52 GiB
        let instances = |demand| {
            instances_for_queued_memory(Bytes::gib(63), &["r7gd.4xlarge"], &advertised, demand)
        };
        // One advertised instance covers 68.29 GiB; the 63 GiB estimate would buy two.
        assert_eq!(instances(DEMAND_68_29)?, 1);
        // 127.20 GiB needs two advertised instances, not three estimated ones.
        assert_eq!(instances(DEMAND_127_20)?, 2);
        Ok(())
    }

    #[test]
    fn an_unseen_declared_type_buys_like_the_observed_ones() -> TestResult {
        use gang_types::Bytes;

        let types = ["r7gd.4xlarge", "r8gd.4xlarge"];
        let instances = |advertised: &[(&str, Bytes)], demand| {
            instances_for_queued_memory(Bytes::gib(63), &types, advertised, demand)
        };
        // Before any declared type is observed, the 63 GiB estimate sizes the fleet.
        assert_eq!(instances(&[], DEMAND_68_29)?, 2);
        // Once r7gd advertises 122.52 GiB, the unseen r8gd is sized like it.
        let observed = ("r7gd.4xlarge", Bytes::mib(125_460));
        assert_eq!(instances(&[observed], DEMAND_68_29)?, 1);
        assert_eq!(instances(&[observed], DEMAND_127_20)?, 2);
        Ok(())
    }

    #[test]
    fn unowned_refresh_gap_is_transient_then_terminates_and_replaces_once() -> TestResult {
        let (mut reconciler, mut fleets, hosted) = fixture(1, true, false)?;
        let mut plan = Plan::new();
        reconciler.reconcile(&mut fleets, &hosted, time(0), &mut plan);
        assert!(plan.steps.is_empty());
        assert_eq!(reconciler.census[0].census.transient, 1);
        reconciler.reconcile(&mut fleets, &hosted, time(29), &mut plan);
        assert!(plan.steps.is_empty());
        reconciler.reconcile(&mut fleets, &hosted, time(30), &mut plan);
        assert!(matches!(
            plan.steps.as_slice(),
            [
                PlanStep {
                    action: Action::Terminate {
                        cause: TerminationCause::DrainFinished,
                        ..
                    },
                    ..
                },
                PlanStep {
                    action: Action::ScaleOut { from: 0, to: 1, .. },
                    ..
                },
            ]
        ));
        // A provider may still list the ordered instance; that does not compound purchases.
        reconciler.reconcile(&mut fleets, &hosted, time(31), &mut plan);
        assert!(plan.steps.is_empty());
        Ok(())
    }

    #[test]
    fn partial_owned_cordon_repairs_silently_without_terminating() -> TestResult {
        let (mut reconciler, mut fleets, hosted) = fixture(0, false, true)?;
        let mut plan = Plan::new();
        for seconds in [0, 60, 600] {
            reconciler.reconcile(&mut fleets, &hosted, time(seconds), &mut plan);
            assert!(matches!(
                plan.steps.as_slice(),
                [PlanStep {
                    action: Action::ReinforceDrain(_),
                    ..
                }]
            ));
            assert!(
                plan.steps
                    .iter()
                    .all(|step| step.audit_event(plan.at, &fleets[0].policy.name).is_none())
            );
        }
        Ok(())
    }

    #[test]
    fn warmed_partial_cordon_repair_reuses_owned_worker_ids() -> TestResult {
        let (mut reconciler, mut fleets, hosted) = fixture(0, false, true)?;
        let mut plan = Plan::new();
        for _ in 0..3 {
            reconciler.reconcile(&mut fleets, &hosted, time(0), &mut plan);
        }
        let allocations = allocation_counter::measure(|| {
            reconciler.reconcile(&mut fleets, &hosted, time(0), &mut plan);
        });
        assert_eq!(allocations.count_total, 0);
        assert!(matches!(
            plan.steps.as_slice(),
            [PlanStep {
                action: Action::ReinforceDrain(_),
                ..
            }]
        ));
        Ok(())
    }

    #[test]
    fn launch_failure_with_need_between_usable_and_desired_withdraws() -> TestResult {
        let (mut reconciler, mut fleets, hosted) = fixture(3, false, false)?;
        fleets[0].supply.desired = 6;
        fleets[0].supply.launch_failure = Some(gang_spi::LaunchFailure {
            reason: "capacity".into(),
        });
        let mut plan = Plan::new();
        reconciler.reconcile(&mut fleets, &hosted, time(0), &mut plan);
        assert!(matches!(
            plan.steps.as_slice(),
            [PlanStep {
                action: Action::Withdraw { from: 6, to: 3 },
                ..
            },]
        ));
        Ok(())
    }

    #[test]
    fn skipped_pass_resets_n_one_to_zero_dwell_without_waiting_for_idle_timeout() -> TestResult {
        let (mut reconciler, mut fleets, hosted) = fixture(0, false, false)?;
        let mut plan = Plan::new();
        for seconds in [0, 60, 359] {
            reconciler.reconcile(&mut fleets, &hosted, time(seconds), &mut plan);
            assert!(plan.steps.is_empty());
        }
        reconciler.interrupt();
        for seconds in [1_000, 1_299] {
            reconciler.reconcile(&mut fleets, &hosted, time(seconds), &mut plan);
            assert!(plan.steps.is_empty());
        }
        reconciler.reconcile(&mut fleets, &hosted, time(1_300), &mut plan);
        assert!(matches!(plan.steps.as_slice(), [
            PlanStep { action: Action::StartDrain { reason: DrainReason::Utilization, summary: Some(summary), .. }, .. },
        ] if summary.dwell == Duration::from_mins(5)));
        Ok(())
    }

    #[test]
    fn purchase_target_caps_retained_drains_and_never_overflows() {
        assert_eq!(purchase_target(4, 1, 4), 4);
        assert_eq!(purchase_target(2, 1, 4), 3);
        assert_eq!(purchase_target(u32::MAX, 1, 4), 4);
    }

    #[test]
    fn victim_order_prefers_empty_time_before_release_tier_or_running_count() -> TestResult {
        let a = worker_id("i-0abc123")?;
        let b = worker_id("i-0abc124")?;
        assert!(
            victim_order(
                (Duration::from_secs(1), false, 5, &a),
                (Duration::from_secs(2), true, 1, &b)
            )
            .is_lt()
        );
        assert!(
            victim_order(
                (Duration::ZERO, true, 5, &b),
                (Duration::ZERO, false, 1, &a)
            )
            .is_lt()
        );
        assert!(
            victim_order(
                (Duration::ZERO, false, 1, &b),
                (Duration::ZERO, false, 2, &a)
            )
            .is_lt()
        );
        assert!(
            victim_order(
                (Duration::ZERO, false, 1, &a),
                (Duration::ZERO, false, 1, &b)
            )
            .is_lt()
        );
        Ok(())
    }

    #[test]
    fn hosted_counts_running_across_partially_draining_connections() -> TestResult {
        let workers = [
            WorkerState {
                placement: gang_spi::WorkerPlacement::default(),
                id: worker_id("i-0abc123")?,
                fleet: gang_types::FleetName::try_new("workers")?,
                environment: None,
                running_actions: 3,
                max_inflight_actions: None,
                capacity: None,
                reserved: None,
                cache: None,
                paused: false,
                draining: false,
                current_build: true,
                last_seen: Timestamp::default(),
            },
            WorkerState {
                placement: gang_spi::WorkerPlacement::default(),
                id: worker_id("i-0abc124")?,
                fleet: gang_types::FleetName::try_new("workers")?,
                environment: None,
                running_actions: 2,
                max_inflight_actions: None,
                capacity: None,
                reserved: None,
                cache: None,
                paused: false,
                draining: true,
                current_build: true,
                last_seen: Timestamp::default(),
            },
        ];
        let mut hosted = Hosted::default();
        for (index, worker) in workers.iter().enumerate() {
            hosted.add(
                index,
                Seen {
                    activity: Activity::from(worker),
                    since: Tick::default(),
                },
                &workers,
            );
        }
        assert_eq!(hosted.running, 5);
        assert!(hosted.serving && hosted.busy);
        Ok(())
    }
}
