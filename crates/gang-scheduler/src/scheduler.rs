//! Deterministic single-owner scheduling state machine (`§5.1`).
//!
//! [`Scheduler`] composes admission, `QoS`, fitting, capacity facts, priority queues, distributed
//! placement, attempt lifecycle, escalation, timers, cordons, handoff, learning, and projections
//! behind a pure `&mut self` API with caller-owned [`Effects`] output buffers.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use gang_clock::{Tick, Timestamp};
use gang_config::{ActionsConfig, ScalingConfig};
use gang_spi::{
    ActionsView, ControllerDrain, LearnedChange, LearnedHistory, ListingLimits, Phase, QueueEnd,
    ReplacementReason, SchedulerSnapshot, WorkerCacheStats,
};
use gang_types::{
    ActionEnvironment, ActionResources, AttemptId, BuildId, Bytes, FleetCatalog, FleetCountError,
    FleetName, FleetSet, InstanceId, OperationName,
};
use thiserror::Error;

use crate::admission::{
    ActionProfile, AdmissionContext, AdmissionError, AdmissionOutcome, AdmissionRequest,
    admit_action,
};
use crate::attempts::{
    AcceptOutcome, AttemptKey, AttemptUsage, Attempts, CompletedOutcome, CompletedReport,
    CompletionStatus, DeclineOutcome, DeclineReason, ExecutedOutcome, ExecutedReport, PublishEvent,
    TerminalFailure, Termination,
};
use crate::backfill::{
    Backfill, BackfillKind, BackfillLease, BackfillStop, ProjectedFit, ReleaseSchedules,
};
use crate::capacity::CapacityCatalog;
use crate::cordons::{Census, CordonError, CordonRegistry};
use crate::fitting::{ClientFloors, HistoryKeys, LearnedReservation};
use crate::graces::RootfsGraces;
use crate::handoff::{ControllerHandOff, HandOffEffects, HandOffError};
use crate::learned::Learned;
use crate::listing::fill_actions;
use crate::operations::{Now, OperationKey, OperationStage, Operations};
use crate::placement::{PlacedAssignment, ScanTarget, place_with_backfill, scan_queue};
use crate::queue::{OperationQueue, QueueKey};
use crate::servable::Servable;
use crate::sketch::{LiveUsage, MemoryDemand, SketchError, SketchKey};
use crate::snapshot::fill_snapshot;
use crate::timers::{TimerQueue, TimerSubject, on_timer as sweep_timers};
use crate::workers::{RegistrationError, WorkerKey, WorkerRegistration, WorkerRegistry};
use crate::{CompletedObservation, Effect, Effects, OperationUpdate, RequeueCause};

/// Pure scheduling policy parameters supplied when constructing [`Scheduler`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerPolicy {
    /// Action scheduling, retry, and resource estimation policy.
    pub actions: ActionsConfig,
    /// Rate estimation and scaling policy.
    pub scaling: ScalingConfig,
    /// Controller Gang package version used to report exact build freshness.
    pub expected_gang_version: String,
    /// Timeout before an unacknowledged `Assign` triggers worker-loss retry.
    pub dispatch_ack_timeout: Duration,
    /// Maximum non-fitting queued entries skipped per dispatch scan.
    pub dispatch_scan_limit: usize,
    /// Silence timeout before a connected worker is dropped.
    pub worker_timeout: Duration,
    /// Timeout before a zero-watcher non-terminal operation is dropped or cancelled.
    pub client_action_timeout: Duration,
    /// Whole-attempt execution deadline budget (including transfers).
    pub attempt_budget: Duration,
    /// Maximum time from `Executed` to `Completed`, also bounded by `attempt_budget`.
    /// Worker heartbeats never extend this deadline.
    pub completion_timeout: Duration,
    /// Per-term deterministic seed mixed into minted `UUIDv4` [`AttemptId`]s.
    pub attempt_seed: u64,
}

impl Default for SchedulerPolicy {
    fn default() -> Self {
        Self {
            actions: ActionsConfig::default(),
            scaling: ScalingConfig::default(),
            expected_gang_version: env!("CARGO_PKG_VERSION").to_owned(),
            dispatch_ack_timeout: Duration::from_secs(10),
            dispatch_scan_limit: 256,
            worker_timeout: Duration::from_secs(10),
            client_action_timeout: Duration::from_mins(10),
            attempt_budget: Duration::from_mins(20),
            completion_timeout: Duration::from_mins(6),
            attempt_seed: 0,
        }
    }
}

/// Errors constructing a [`Scheduler`] from policy, fleet catalog, and [`Learned`] state.
#[derive(Debug, PartialEq, Eq, Error)]
pub enum PolicyError {
    /// Dispatch limits must be positive and cover every configured fleet.
    #[error("dispatch limits must cover all fleets with nonzero values")]
    DispatchLimits,
    /// Fleet catalog exceeded `MAX_FLEETS`.
    #[error(transparent)]
    FleetCount(#[from] FleetCountError),
    /// Supplied [`Learned`] rate table fleet count did not match `catalog.len()`.
    #[error("learned rate table has {actual} fleets, expected {expected}")]
    FleetCountMismatch {
        /// Number of fleets in `FleetCatalog`.
        expected: usize,
        /// Number of fleets in `Learned::rates`.
        actual: usize,
    },
    /// A required scheduler timeout or limit was zero.
    #[error("scheduler policy setting `{setting}` must be nonzero")]
    ZeroSetting {
        /// Name of the invalid zero setting.
        setting: &'static str,
    },
}

/// Errors returned by [`Scheduler::execute`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ExecuteError {
    /// The controller operation name does not have a canonical UUID identifier.
    #[error("invalid operation name")]
    InvalidOperationName,
    /// Controller leadership handoff has started and new dispatches/admissions are frozen.
    #[error("controller is handing off leadership")]
    HandingOff,
    /// Admission or registry rejection.
    #[error(transparent)]
    Admission(#[from] AdmissionError),
}

/// Errors returned by [`Scheduler::register`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RegisterError {
    /// Controller leadership handoff has started and new worker registrations are frozen.
    #[error("controller is handing off leadership")]
    HandingOff,
    /// Worker registration failed validation or slab capacity.
    #[error(transparent)]
    Registration(#[from] RegistrationError),
}

/// Worker `Executed` event payload passed to [`Scheduler::on_worker`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerExecuted {
    /// Wire `AttemptId` reported by the worker.
    pub attempt_id: AttemptId,
    /// Measured CPU, memory, disk, and OOM counters.
    pub usage: AttemptUsage,
    /// How the worker reports the execution ended.
    pub termination: Termination,
    /// Side-channel `failure: memory` signal (applied only if no kill was already classified).
    pub side_channel_memory_failure: bool,
}

/// Worker `Completed` event payload passed to [`Scheduler::on_worker`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerCompleted {
    /// Wire `AttemptId` reported by the worker.
    pub attempt_id: AttemptId,
    /// Execution completion status.
    pub status: CompletionStatus,
    /// Worker-reported `(execution_started_at, execution_completed_at)` timestamps, if valid.
    pub execution_timestamps: Option<(Timestamp, Timestamp)>,
}

/// Inbound worker protocol events handled by [`Scheduler::on_worker`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerEvent {
    /// Worker acknowledged an `Assign` before `ack_deadline`.
    Accept {
        /// Wire identifier of the accepted attempt.
        attempt_id: AttemptId,
    },
    /// Worker declined an offered `Assign`.
    Decline {
        /// Wire identifier of the declined attempt.
        attempt_id: AttemptId,
        /// Why the worker declined the offer.
        reason: DeclineReason,
    },
    /// Action process exited on the worker; CPU and memory are free, disk remains until `Completed`.
    Executed(WorkerExecuted),
    /// Outputs uploaded and attempt fully retired on the worker; disk is free.
    Completed(WorkerCompleted),
    /// Periodic worker heartbeat with optional cache stats and authoritative memory capacity.
    KeepAlive {
        /// Latest fast/slow store counters, if reported.
        cache: Option<WorkerCacheStats>,
        /// Latest physical/post-reserve memory capacity fact, if reported.
        memory_capacity: Option<Bytes>,
        /// Most recent sampled CPU load.
        load: Option<crate::workers::WorkerLoadSnapshot>,
        /// What each running attempt used over its last five samples, or `None` from a worker
        /// that does not list them.
        attempt_cpu: Option<Vec<crate::workers::AttemptCpuReport>>,
        /// Material live usage increases for active attempts.
        inflight: Vec<crate::attempts::AttemptUsageUpdate>,
    },
    /// The worker's current finite slot ceiling, after accounting for deferred retirement.
    EffectiveSlots(u32),
    /// Worker announced graceful shutdown and must receive no new work.
    GoingAway,
}

/// How a client `Execute` was admitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Admission {
    /// It started a new operation.
    Started(OperationKey),
    /// It joined a live operation with the same action.
    Joined {
        /// The live operation.
        key: OperationKey,
        /// The name the joining request asked for.
        joiner: OperationName,
    },
}

impl Admission {
    /// The operation the request now watches.
    #[must_use]
    pub const fn operation(&self) -> OperationKey {
        match self {
            Self::Started(key) | Self::Joined { key, .. } => *key,
        }
    }
}

/// Single-owner deterministic scheduler state machine (`§5.1`).
#[derive(Debug)]
pub struct Scheduler {
    policy: SchedulerPolicy,
    capacity: CapacityCatalog,
    operations: Operations,
    queue: OperationQueue,
    workers: WorkerRegistry,
    cordons: CordonRegistry,
    attempts: Attempts,
    timers: TimerQueue,
    handoff: ControllerHandOff,
    learned: Learned,
    profiles: HashMap<OperationKey, ActionProfile>,
    promoted: Vec<WorkerKey>,
    history_operations: HashMap<SketchKey, BTreeSet<OperationKey>>,
    /// Reused buffer of the siblings a history change refits.
    sibling_scratch: Vec<OperationKey>,
    /// The names of the armed per-identity grace timers.
    graces: RootfsGraces,
    /// Live operations by each fleet matching their declared properties, so a capacity change
    /// refits only the operations it can affect.
    matching_operations: Vec<BTreeSet<OperationKey>>,
    placement_scratch: Vec<PlacedAssignment>,
    release_schedules: ReleaseSchedules,
    handoff_scratch: HandOffEffects,
    next_attempt_seq: u64,
}

/// A queued pinned action to fail.
struct PinnedFailure {
    key: OperationKey,
    operation: OperationName,
    /// The rootfs it is pinned to.
    environment: ActionEnvironment,
    /// The fleets matching its declared properties, which scope the identities the refusal lists.
    candidates: FleetSet,
}

/// What [`Scheduler::examine_pin`] found for one queued pinned action.
enum PinState {
    /// A candidate fleet serves the pin.
    Served,
    /// Nothing serves the pin yet; the grace ends at the tick.
    Waiting(Tick),
    /// The grace ended or the pin was retired: fail the action.
    Unserved(PinnedFailure),
}

/// Whether a refit runs when the operation's request and demand are unchanged.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Refit {
    /// Capacity changed, so the same request may fit differently.
    Always,
    /// Only history changed, so an unchanged request would fit the same.
    IfRequestChanged,
}

#[derive(Clone, Copy)]
enum Disconnect {
    Fault,
    BackfillFence,
}

impl Scheduler {
    fn insert_profile(&mut self, operation: OperationKey, profile: ActionProfile) {
        if let Some(history_key) = profile.history.key() {
            self.history_operations
                .entry(history_key.clone())
                .or_default()
                .insert(operation);
        }
        for fleet in profile.matching {
            if let Some(operations) = self.matching_operations.get_mut(fleet) {
                operations.insert(operation);
            }
        }
        self.profiles.insert(operation, profile);
    }

    fn remove_profile(&mut self, operation: OperationKey) {
        let Some(profile) = self.profiles.remove(&operation) else {
            return;
        };
        for fleet in profile.matching {
            if let Some(operations) = self.matching_operations.get_mut(fleet) {
                operations.remove(&operation);
            }
        }
        let Some(key) = profile.history.key() else {
            return;
        };
        if let Some(operations) = self.history_operations.get_mut(key) {
            operations.remove(&operation);
            if operations.is_empty() {
                self.history_operations.remove(key);
            }
        }
    }

    /// The live usage of the running attempts sharing history `key`.
    fn live_usage(&self, key: &SketchKey) -> LiveUsage {
        self.attempts.live_usage(key)
    }

    /// The history key `attempt` bounds while it runs, with that bound now.
    fn live_bound(&self, attempt: AttemptKey) -> Option<(SketchKey, LiveUsage)> {
        let key = self.attempts.live_key(attempt)?;
        Some((key.clone(), self.live_usage(key)))
    }

    /// Refits the siblings of each history key whose live usage changed from `before`, as its
    /// shape may have changed, and returns the fleets whose queues changed.
    fn refit_live_changes(
        &mut self,
        before: impl IntoIterator<Item = (SketchKey, LiveUsage)>,
        now: Now,
    ) -> FleetSet {
        let mut opened = FleetSet::EMPTY;
        for (key, live) in before {
            if self.live_usage(&key) != live {
                opened |= self.refit_siblings_of(&key, now, None);
            }
        }
        opened
    }

    /// Refits the live operations sharing the history `key` after its shape changed, skipping the
    /// one whose attempt `completed`, and returns the fleets whose queues changed. Every change to
    /// a history's shape, including one that lowers it, must call this.
    fn refit_siblings_of(
        &mut self,
        key: &SketchKey,
        now: Now,
        completed: Option<OperationKey>,
    ) -> FleetSet {
        let mut siblings = std::mem::take(&mut self.sibling_scratch);
        siblings.clear();
        if let Some(operations) = self.history_operations.get(key) {
            siblings.extend(operations.iter().copied());
        }
        let mut opened = FleetSet::EMPTY;
        for &operation in &siblings {
            if completed != Some(operation) {
                opened |= self
                    .refit_from(operation, now, Refit::IfRequestChanged)
                    .unwrap_or_default();
            }
        }
        self.sibling_scratch = siblings;
        opened
    }

    /// Refits the live operations matching a `changed` fleet from their history, so actions
    /// fitted to estimates or to workers that left fit the capacity now observed, and returns the
    /// fleets whose queues changed. Each changed fleet costs one index lookup, so the work is
    /// proportional to the affected operations. A running operation's reservation is only the
    /// plan its next placement uses (each attempt holds its own copy on the worker's ledger), so
    /// it is refitted too and requeues already fitted.
    fn refit_affected(&mut self, changed: FleetSet, now: Now) -> FleetSet {
        let mut affected = Vec::new();
        for fleet in changed {
            if let Some(operations) = self.matching_operations.get(fleet) {
                affected.extend(operations.iter().copied());
            }
        }
        affected.sort_unstable();
        affected.dedup();
        let mut opened = FleetSet::EMPTY;
        for operation in affected {
            opened |= self.refit_with_history(operation, now);
        }
        opened
    }

    /// Refits `operation` from its own history at the current capacity and serving, returning the
    /// fleets whose queues changed.
    fn refit_with_history(&mut self, operation: OperationKey, now: Now) -> FleetSet {
        self.refit_from(operation, now, Refit::Always)
            .unwrap_or_default()
    }

    /// The fleets `operation` is admitted to now: matching its declared properties, serving its
    /// rootfs pin and holding its floors (ADR-70).
    fn admitted(&self, operation: OperationKey) -> FleetSet {
        let Some((profile, op)) = self
            .profiles
            .get(&operation)
            .zip(self.operations.get(operation))
        else {
            return FleetSet::EMPTY;
        };
        profile.admitted(self.capacity.current(), &op.environment, &self.workers)
    }

    /// The fleets `operation` is fitted to: those it is admitted to, or, while no fleet serves
    /// its rootfs pin, those it could run on once one does. A pinned action waiting for its
    /// rootfs so stays fitted to the capacity of the time, and `settle_pins` decides whether it
    /// may keep waiting.
    fn fitted_fleets(&self, operation: OperationKey) -> FleetSet {
        let admitted = self.admitted(operation);
        if !admitted.is_empty() {
            return admitted;
        }
        self.profiles
            .get(&operation)
            .map_or(FleetSet::EMPTY, |profile| {
                profile.eligible(self.capacity.current())
            })
    }

    /// The learned reservation and demand `operation`'s history asks for now, resolved over its
    /// exact keys as admission resolves them and bounded by its largest fitted ceiling.
    fn learned_for(&mut self, operation: OperationKey, now: Now) -> Option<LearnedReservation> {
        let admitted = self.fitted_fleets(operation);
        let profile = self.profiles.get(&operation)?;
        let catalog = self.capacity.current();
        let live = profile
            .history
            .key()
            .map_or_else(LiveUsage::default, |key| self.live_usage(key));
        Some(crate::fitting::lookup_history_keys(
            self.learned.histories_mut().resource_mut(),
            &profile.history,
            live,
            now.wall.as_unix_millis() / 1000,
            &self.policy.actions.cold_start,
            crate::fitting::LearnedBounds::for_admitted(catalog, admitted, profile.floors),
        ))
    }

    /// Points an escalated `operation` at the admitted fleets that hold its escalation, which may
    /// lie outside the candidates learned demand narrowed it to. The escalation owns the
    /// reservation it set; later refits keep it as a floor.
    fn follow_escalation(&mut self, operation: OperationKey, now: Now) {
        let Some(learned) = self.learned_for(operation, now) else {
            return;
        };
        let admitted = self.fitted_fleets(operation);
        let Some((profile, op)) = self
            .profiles
            .get_mut(&operation)
            .zip(self.operations.get(operation))
        else {
            return;
        };
        profile.memory_demand = learned.memory_demand;
        let candidates = crate::fitting::candidate_fleets(
            self.capacity.current(),
            admitted,
            profile.memory_demand,
            self.capacity.memory_observed(),
            (op.escalated_memory, op.escalated_disk),
        );
        self.operations
            .set_candidates(operation, candidates, &mut self.queue);
    }

    /// Refits a live `operation` to the reservation its history asks for, exactly as a fresh
    /// admission would learn it, floored only by the operation's own escalation, never by an
    /// earlier fit (ADR-70), so the reservation rises and falls with history, capacity and
    /// serving. Returns `None` when skipped, else the fleets whose queues changed.
    fn refit_from(&mut self, operation: OperationKey, now: Now, when: Refit) -> Option<FleetSet> {
        if self
            .operations
            .get(operation)
            .is_none_or(|op| op.stage.is_terminal())
        {
            return None;
        }
        let learned = self.learned_for(operation, now)?;
        let op = self.operations.get(operation)?;
        let profile = self.profiles.get(&operation)?;
        let requested = ActionResources {
            memory: learned.resources.memory.max(op.escalated_memory),
            disk: learned.resources.disk.max(op.escalated_disk),
            ..learned.resources
        };
        let demand = learned.memory_demand;
        let cpu_demand = learned.cpu_demand;
        if when == Refit::IfRequestChanged
            && requested == profile.requested
            && cpu_demand == profile.cpu_demand
            && demand == profile.memory_demand
        {
            return None;
        }
        Some(self.refit(operation, requested, cpu_demand, demand))
    }

    /// Sets a live operation's candidates from its admitted fleets ([`candidate_fleets`]) and
    /// fits `requested` there (ADR-70), returning the fleets whose queues changed. Starting from
    /// the admitted fleets lets a refit widen the candidates as well as narrow them. When those
    /// fleets cannot fit it, every admitted fleet stays a candidate. Learned demand never fails
    /// an operation.
    ///
    /// [`candidate_fleets`]: crate::fitting::candidate_fleets
    fn refit(
        &mut self,
        operation: OperationKey,
        requested: ActionResources,
        cpu_demand: Option<u64>,
        demand: MemoryDemand,
    ) -> FleetSet {
        let admitted = self.fitted_fleets(operation);
        let Some((profile, op)) = self
            .profiles
            .get(&operation)
            .zip(self.operations.get(operation))
        else {
            return FleetSet::EMPTY;
        };
        let before = (op.candidates, op.reservation, op.expected_cpu_millicores);
        let catalog = self.capacity.current();
        let holding = crate::fitting::candidate_fleets(
            catalog,
            admitted,
            demand,
            self.capacity.memory_observed(),
            (op.escalated_memory, op.escalated_disk),
        );
        let fit_in = |fleets| {
            crate::fitting::fit_reservation(
                catalog,
                fleets,
                &BTreeMap::new(),
                profile.floors,
                crate::fitting::LearnedDemand {
                    resources: requested,
                    cpu_demand,
                },
                self.policy.actions.memory.min_reservation,
                self.policy.actions.disk.min_reservation,
            )
        };
        let (candidates, fit) = match fit_in(holding) {
            Ok(fit) => (holding, fit),
            Err(_) => match fit_in(admitted) {
                Ok(fit) => (admitted, fit),
                Err(_) => return FleetSet::EMPTY,
            },
        };
        self.operations
            .set_candidates(operation, candidates, &mut self.queue);
        if let Some(profile) = self.profiles.get_mut(&operation) {
            profile.requested = requested;
            profile.cpu_demand = cpu_demand;
            profile.memory_demand = demand;
        }
        self.apply_live_fit(operation, fit);
        if before == (candidates, fit.reservation, fit.expected_cpu_millicores) {
            return FleetSet::EMPTY;
        }
        let mut opened = before.0;
        opened |= candidates;
        opened
    }

    /// Applies a refit. A held head whose reservation changed loses the backfill shadow projected
    /// for the old one; the post-refit dispatch projects a new one and bounds the leases on its
    /// worker by it, so a smaller head is not delayed past its new fit by leases granted earlier.
    fn apply_live_fit(&mut self, operation: OperationKey, fit: crate::fitting::FittedPlan) {
        if let Some(op) = self.operations.get_mut(operation) {
            if op.reservation != fit.reservation
                || op.expected_cpu_millicores != fit.expected_cpu_millicores
            {
                self.queue.void_block(operation, op);
                self.queue
                    .reproject_backfill(QueueKey::new(op.priority, op.seq, operation));
            }
            op.reservation = fit.reservation;
            op.cpu_weight =
                crate::qos::weight_for_reservation(op.priority, op.reservation.cpu_millicores);
            op.expected_cpu_millicores = fit.expected_cpu_millicores;
            op.learned_reservation = fit.learned_reservation;
        }
        if let Some(profile) = self.profiles.get_mut(&operation) {
            profile.cpu_before_memory_fit = fit.cpu_before_memory_fit;
            profile.fitted_fleet = fit.fleet;
        }
    }

    /// Constructs a new [`Scheduler`] term from `policy`, `catalog`, and `learned` (`§5.1`).
    ///
    /// # Errors
    ///
    /// Returns [`PolicyError`] if `catalog` exceeds `MAX_FLEETS`, `learned`'s fleet count
    /// mismatches `catalog`, or any required timeout/limit setting is zero.
    pub fn new(
        policy: SchedulerPolicy,
        catalog: &FleetCatalog,
        learned: Learned,
    ) -> Result<Self, PolicyError> {
        if policy.dispatch_scan_limit == 0 {
            return Err(PolicyError::ZeroSetting {
                setting: "dispatch_scan_limit",
            });
        }
        if policy.dispatch_ack_timeout.is_zero() {
            return Err(PolicyError::ZeroSetting {
                setting: "dispatch_ack_timeout",
            });
        }
        if policy.worker_timeout.is_zero() {
            return Err(PolicyError::ZeroSetting {
                setting: "worker_timeout",
            });
        }
        if policy.client_action_timeout.is_zero() {
            return Err(PolicyError::ZeroSetting {
                setting: "client_action_timeout",
            });
        }
        if policy.attempt_budget.is_zero() {
            return Err(PolicyError::ZeroSetting {
                setting: "attempt_budget",
            });
        }
        if policy.completion_timeout.is_zero() {
            return Err(PolicyError::ZeroSetting {
                setting: "completion_timeout",
            });
        }
        if learned.rates().fleet_count() != catalog.len() {
            return Err(PolicyError::FleetCountMismatch {
                expected: catalog.len(),
                actual: learned.rates().fleet_count(),
            });
        }

        let mut queue = OperationQueue::new(catalog.len())?;
        queue.set_headroom_tuning(
            policy.actions.headroom,
            policy.actions.backfill_cleanup_grace(),
        );
        let mut workers = WorkerRegistry::from_catalog(catalog)?;
        workers.set_cpu_tuning(policy.actions.cpu);
        let cordons = CordonRegistry::from_catalog(catalog)?;
        let capacity =
            CapacityCatalog::new(catalog.clone(), policy.scaling.capacity_mismatch_percent);

        Ok(Self {
            operations: Operations::new(),
            policy,
            capacity,
            queue,
            workers,
            cordons,
            attempts: Attempts::new(),
            timers: TimerQueue::new(),
            handoff: ControllerHandOff::new(),
            learned,
            profiles: HashMap::new(),
            promoted: Vec::new(),
            history_operations: HashMap::new(),
            sibling_scratch: Vec::new(),
            graces: RootfsGraces::default(),
            matching_operations: vec![BTreeSet::new(); catalog.fleets().len()],
            placement_scratch: Vec::new(),
            release_schedules: ReleaseSchedules::default(),
            handoff_scratch: HandOffEffects::default(),
            next_attempt_seq: 1,
        })
    }

    /// Returns the immutable scheduling policy.
    #[must_use]
    pub const fn policy(&self) -> &SchedulerPolicy {
        &self.policy
    }

    /// Returns the capacity catalog reflecting connected workers' observations.
    #[must_use]
    pub const fn capacity(&self) -> &CapacityCatalog {
        &self.capacity
    }

    /// Returns the operation registry.
    #[must_use]
    pub const fn operations(&self) -> &Operations {
        &self.operations
    }

    /// Returns the priority operation queue.
    #[must_use]
    pub const fn queue(&self) -> &OperationQueue {
        &self.queue
    }

    /// Partitions the unreserved (idle) CPU, memory, and empty-worker counts of `fleet` into
    /// genuinely free, held-for-drain, and draining workers.
    #[must_use]
    pub fn fleet_idle_capacity(&self, fleet: usize) -> crate::FleetIdleCapacity {
        self.workers.fleet_idle_capacity(fleet, |worker| {
            self.queue.holder_of(fleet, worker).is_some()
        })
    }

    /// Makes the oldest queued ticks that are not known exact again. It walks the queue.
    pub fn repair_pending_oldest(&mut self) {
        self.queue.repair_pending_oldest(&self.operations);
    }

    /// Returns the connected worker registry.
    #[must_use]
    pub const fn workers(&self) -> &WorkerRegistry {
        &self.workers
    }

    /// Returns the physical instance cordon registry.
    #[must_use]
    pub const fn cordons(&self) -> &CordonRegistry {
        &self.cordons
    }

    /// Returns the active and post-execution attempt registry.
    #[must_use]
    pub const fn attempts(&self) -> &Attempts {
        &self.attempts
    }

    /// Returns the admission profile of a live operation admitted by this scheduler.
    #[must_use]
    pub fn profile(&self, operation: OperationKey) -> Option<&ActionProfile> {
        self.profiles.get(&operation)
    }

    /// The live operations sharing `operation`'s history key, which a change to that history
    /// refits.
    #[cfg(any(test, feature = "test-support"))]
    pub fn history_siblings(&self, operation: OperationKey) -> impl Iterator<Item = OperationKey> {
        self.profiles
            .get(&operation)
            .and_then(|profile| profile.history.key())
            .and_then(|key| self.history_operations.get(key))
            .into_iter()
            .flatten()
            .copied()
    }

    /// The live operations matching `fleet`'s declared properties, which a capacity change on
    /// `fleet` refits.
    #[cfg(any(test, feature = "test-support"))]
    pub fn matching_operations(&self, fleet: usize) -> impl Iterator<Item = OperationKey> + '_ {
        self.matching_operations
            .get(fleet)
            .into_iter()
            .flatten()
            .copied()
    }

    /// Returns the cooperative handoff coordinator.
    #[must_use]
    pub const fn handoff(&self) -> &ControllerHandOff {
        &self.handoff
    }

    /// Admits a client `Execute` request, deduplicating/promoting or enqueueing and attempting
    /// immediate placement (`§5.1`, `§5.3`).
    ///
    /// # Errors
    ///
    /// Returns [`ExecuteError::HandingOff`] if leadership handoff has started, or
    /// [`ExecuteError::Admission`] if no fleet accepts the request or registration fails.
    pub fn execute(
        &mut self,
        now: Now,
        request: AdmissionRequest,
        out: &mut Effects,
    ) -> Result<OperationKey, ExecuteError> {
        self.admit(now, request, out)
            .map(|admission| admission.operation())
    }

    /// Like [`execute`](Self::execute), and says whether the request started an operation or
    /// joined a live one, with the name it asked for.
    ///
    /// # Errors
    ///
    /// As [`execute`](Self::execute).
    pub fn admit(
        &mut self,
        now: Now,
        request: AdmissionRequest,
        out: &mut Effects,
    ) -> Result<Admission, ExecuteError> {
        if !self.handoff.allows_dispatch() {
            return Err(ExecuteError::HandingOff);
        }
        let context = AdmissionContext {
            actions: &self.policy.actions,
            capacity: &self.capacity,
            workers: &self.workers,
        };
        let attempts = &self.attempts;
        let outcome = admit_action(
            request,
            now,
            &context,
            |key| attempts.live_usage(key),
            self.learned.histories_mut().resource_mut(),
            &mut self.operations,
            &mut self.queue,
        )?;

        match outcome {
            AdmissionOutcome::Inserted {
                key,
                gate_audit,
                profile,
                ..
            } => {
                self.insert_profile(key, profile);
                if let Some(audit) = gate_audit {
                    out.push(Effect::AuditGateTier(audit));
                }
                out.push(Effect::NotifyWatchers {
                    operation: key,
                    event: OperationUpdate::Queued,
                });
                if self
                    .operations
                    .get(key)
                    .is_some_and(|op| op.watchers.is_empty())
                {
                    self.arm_client_less(now, key, out);
                }
                self.try_place_operation(key, now, out);
                Ok(Admission::Started(key))
            }
            AdmissionOutcome::Deduplicated {
                key,
                joiner,
                gate_audit,
                promoted,
                ..
            } => {
                if let Some(audit) = gate_audit {
                    out.push(Effect::AuditGateTier(audit));
                }
                if self
                    .operations
                    .get(key)
                    .is_some_and(|op| !op.watchers.is_empty())
                {
                    self.timers.disarm(TimerSubject::ClientLess(key));
                }
                // A promotion voids the reason the operation last waited, and may let it place.
                if promoted {
                    self.evaluate_unreasoned(now, out);
                }
                Ok(Admission::Joined { key, joiner })
            }
        }
    }

    /// Releases the scheduler entry after the controller takes ownership of the terminal reply.
    pub fn forget_terminal(&mut self, operation: OperationKey) {
        self.operations.forget_terminal(operation, &mut self.queue);
    }

    /// Attaches a watcher of `build` to `operation`, disarming any pending client-less timeout.
    pub fn watch(
        &mut self,
        _now: Now,
        operation: &OperationName,
        build: Option<BuildId>,
    ) -> Option<OperationKey> {
        let key = self.operations.watch_by_name(operation, build)?;
        self.timers.disarm(TimerSubject::ClientLess(key));
        Some(key)
    }

    /// Detaches a watcher of `build` from `key`, arming `client_action_timeout` if watchers drop
    /// to zero.
    pub fn unwatch(
        &mut self,
        now: Now,
        key: OperationKey,
        build: Option<BuildId>,
        out: &mut Effects,
    ) {
        let Some(result) = self.operations.unwatch(key, build, now.tick) else {
            return;
        };
        if result.became_client_less {
            self.arm_client_less(now, key, out);
        }
    }

    fn arm_client_less(&mut self, now: Now, key: OperationKey, out: &mut Effects) {
        self.timers.arm(
            TimerSubject::ClientLess(key),
            now.tick + self.policy.client_action_timeout,
        );
        out.push(Effect::ClientLessArmed {
            operation: key,
            timeout: self.policy.client_action_timeout,
        });
    }

    /// Cancels `key` immediately, dequeuing if queued or emitting `Kill(Cancelled)` if running.
    pub fn cancel(&mut self, now: Now, key: OperationKey, out: &mut Effects) {
        self.timers.disarm(TimerSubject::ClientLess(key));
        let outcome =
            self.attempts
                .on_operation_cancelled(key, &mut self.operations, &mut self.queue);
        if let Some(kill) = outcome.kill {
            self.timers.disarm(TimerSubject::Ack(kill.attempt_key));
            self.record_attempt_end(
                kill.attempt_key,
                now,
                gang_spi::AttemptOutcome::Cancelled,
                out,
            );
            out.push(Effect::KillWorker {
                worker: kill.worker,
                attempt: kill.attempt_key,
                attempt_id: kill.attempt_id,
                reason: kill.reason,
            });
        }
        if outcome.previous_stage == Some(crate::operations::OperationStage::Queued)
            && let Some(op) = self.operations.get(key)
        {
            Self::push_queue_wait_end(
                key,
                op.priority,
                None,
                op.queued_at,
                now,
                QueueEnd::Cancelled,
                out,
            );
        }
        if let Some(publish) = outcome.publish {
            self.push_publish(publish, out);
        }
        if outcome.previous_stage.is_some() {
            self.remove_profile(key);
        }
        self.flush_released_backfills(now);
    }

    /// Registers a newly connected worker generation, synchronizes physical cordons and
    /// drains, refreshes local capacity facts, and performs a worker-driven dispatch scan.
    ///
    /// # Errors
    ///
    /// Returns [`RegisterError::HandingOff`] if leadership handoff has started, or
    /// [`RegisterError::Registration`] on unknown fleet, invalid/duplicate worker id, or full slab.
    pub fn register(
        &mut self,
        now: Now,
        registration: WorkerRegistration,
        out: &mut Effects,
    ) -> Result<WorkerKey, RegisterError> {
        if !self.handoff.allows_registration() {
            return Err(RegisterError::HandingOff);
        }
        let worker_key = self.workers.register(
            now,
            &self.policy.expected_gang_version,
            self.handoff.is_active(),
            registration,
        )?;
        let affected = self
            .cordons
            .on_worker_registered(worker_key, &mut self.workers);
        self.emit_draining_updates(&affected, out);
        if let Some(fleet) = self.workers.get(worker_key).map(|worker| worker.fleet) {
            self.fill_dispatch_slots(fleet, None, now, out);
        }
        let opened = self.refresh_local_capacity_observations(now);
        self.timers.arm(
            TimerSubject::Worker(worker_key),
            now.tick + self.policy.worker_timeout,
        );
        self.dispatch_for_worker(worker_key, now, out);
        self.dispatch_fleets(opened, now, out);
        self.settle_pins(now, &[], &[], out);
        Ok(worker_key)
    }

    /// Sets the physical dispatch limits before accepting sessions. Empty disables the limits.
    ///
    /// # Errors
    /// Returns [`PolicyError::DispatchLimits`] for zero, incomplete, or late configuration.
    pub fn set_dispatch_limits(&mut self, limits: &[u32]) -> Result<(), PolicyError> {
        if self.workers.worker_count() > 0
            || (!limits.is_empty()
                && (limits.len() != self.workers.fleet_count() || limits.contains(&0)))
        {
            return Err(PolicyError::DispatchLimits);
        }
        self.workers.set_dispatch_limits(limits);
        Ok(())
    }

    fn fill_dispatch_slots(
        &mut self,
        fleet: usize,
        preferred: Option<WorkerKey>,
        now: Now,
        out: &mut Effects,
    ) {
        let mut promoted = std::mem::take(&mut self.promoted);
        self.workers
            .fill_dispatch_slots(fleet, preferred, &mut promoted);
        let opened = if promoted.is_empty() {
            FleetSet::EMPTY
        } else {
            self.refresh_local_capacity_observations(now)
        };
        for worker in promoted.drain(..) {
            self.dispatch_for_worker(worker, now, out);
        }
        self.promoted = promoted;
        self.dispatch_fleets(opened, now, out);
    }

    /// Processes one inbound worker protocol event (`Accept`, `Decline`, `Executed`, `Completed`,
    /// `KeepAlive`, or `GoingAway`).
    pub fn on_worker(
        &mut self,
        now: Now,
        worker: WorkerKey,
        event: WorkerEvent,
        out: &mut Effects,
    ) {
        if self.workers.get(worker).is_none() {
            return;
        }
        self.refresh_worker_liveness(now, worker);

        match event {
            WorkerEvent::Accept { attempt_id } => {
                self.handle_accept(now, worker, &attempt_id, out);
            }
            WorkerEvent::Decline { attempt_id, reason } => {
                self.handle_decline(now, worker, &attempt_id, reason, out);
            }
            WorkerEvent::Executed(executed) => {
                self.handle_executed(now, worker, &executed, out);
            }
            WorkerEvent::Completed(completed) => {
                self.handle_completed(now, worker, completed, out);
            }
            WorkerEvent::KeepAlive {
                cache,
                memory_capacity,
                load,
                attempt_cpu,
                inflight,
            } => {
                let mut cooled = false;
                let mut opened = FleetSet::EMPTY;
                if let Some(load) = load
                    && let Some(entry) = self.workers.get_mut(worker)
                {
                    let measured: Option<Vec<(u64, u64, bool)>> = attempt_cpu.map(|reports| {
                        reports
                            .iter()
                            .filter_map(|report| {
                                let assign_seq =
                                    self.attempts.assign_seq_on(&report.attempt_id, worker)?;
                                Some((assign_seq, report.millicores, report.starved))
                            })
                            .collect()
                    });
                    cooled = entry.accept_load(load, measured.as_deref());
                } else if let Some(entry) = self.workers.get_mut(worker) {
                    entry.live_load = None;
                }
                for update in inflight {
                    let history = self
                        .attempts
                        .lookup_id(&update.attempt_id)
                        .and_then(|attempt| self.attempts.get(attempt))
                        .and_then(|attempt| self.profiles.get(&attempt.operation))
                        .and_then(|profile| profile.history.key());
                    if let Some(changed) =
                        self.attempts
                            .ratchet_inflight(worker, &update, &mut self.workers, history)
                    {
                        opened |= self.refit_siblings_of(&changed, now, None);
                    }
                }
                let cleared_hold = self
                    .workers
                    .on_keepalive(worker, now, cache, memory_capacity);
                if memory_capacity.is_some() {
                    opened |= self.refresh_local_capacity_observations(now);
                }
                if cleared_hold == Some(true) || cooled {
                    self.dispatch_for_worker(worker, now, out);
                }
                self.dispatch_fleets(opened, now, out);
            }
            WorkerEvent::EffectiveSlots(slots) => {
                if self
                    .workers
                    .get_mut(worker)
                    .is_some_and(|entry| entry.update_effective_slots(slots))
                {
                    self.dispatch_for_worker(worker, now, out);
                }
            }
            WorkerEvent::GoingAway => {
                if self.workers.set_going_away(worker) {
                    out.push(Effect::SetWorkerDraining {
                        worker,
                        draining: true,
                    });
                    self.maybe_rehome_idle(worker, out);
                }
            }
        }
        self.settle_pins(now, &[], &[], out);
    }

    /// Handles worker stream disconnect: releases all attempts on `worker`, updates local capacity
    /// facts, and requeues or fails affected operations under `max_worker_loss_retries`.
    pub fn on_worker_lost(&mut self, now: Now, worker: WorkerKey, out: &mut Effects) {
        self.disconnect_worker(now, worker, Disconnect::Fault, out);
    }

    fn disconnect_worker(
        &mut self,
        now: Now,
        worker: WorkerKey,
        reason: Disconnect,
        out: &mut Effects,
    ) {
        self.timers.disarm(TimerSubject::Worker(worker));
        let Some(disconnected) = self.workers.disconnect(worker) else {
            return;
        };
        let retired: Option<ActionEnvironment> = disconnected
            .drain()
            .is_retiring()
            .then(|| disconnected.environment().cloned())
            .flatten();
        self.fill_dispatch_slots(disconnected.fleet, None, now, out);
        let mut running: Vec<(SketchKey, LiveUsage)> = Vec::new();
        for &attempt in self.attempts.worker_attempts(worker) {
            if let Some(bound) = self.live_bound(attempt)
                && running.iter().all(|(seen, _)| *seen != bound.0)
            {
                running.push(bound);
            }
        }
        for (operation, attempt) in
            self.attempts
                .lost_attributions(worker, &disconnected.id, now.wall)
        {
            out.push(Effect::RecordAttempt { operation, attempt });
        }
        // `place_requeued` below rescans every fleet, including those this refit changes.
        let _opened = self.refresh_local_capacity_observations(now);
        let loss = match reason {
            Disconnect::Fault => self.attempts.on_worker_lost(
                worker,
                self.policy.actions.max_worker_loss_retries,
                now,
                &mut self.operations,
                &mut self.queue,
            ),
            Disconnect::BackfillFence => {
                self.attempts
                    .on_worker_fenced(worker, now, &mut self.operations, &mut self.queue)
            }
        };
        for attempt_key in loss.removed_attempts {
            self.timers.disarm_attempt(attempt_key);
        }
        for failed in loss.failed {
            self.cleanup_terminal_publish(&failed);
            self.push_publish(failed, out);
        }
        Self::report_backfill_requeues(loss.preempted, loss.wasted_cpu, out);
        // `place_requeued` below rescans every fleet these refits change.
        let _opened = self.refit_live_changes(running, now);
        self.place_requeued(loss.requeued, now, out);
        self.settle_pins(now, retired.as_slice(), &[], out);
    }

    /// Fails the queued pinned actions that no candidate fleet serves any more, so they never wait
    /// for a worker that cannot come.
    ///
    /// Work is event-driven. An identity is scanned when a fleet stopped or started serving it,
    /// when a worker retired for good with it, or when its grace timer fired; a requeued action
    /// is examined alone. Each scanned action is refitted first, so its candidates follow the
    /// fleets serving its rootfs now. A pass with nothing to examine
    /// costs nothing. A transient disconnect is not retirement: an unserved action gets one
    /// `worker_timeout` for a worker to reconnect, held by one timer per identity, so attempts
    /// requeued by a keepalive blip survive. `retired` names the identities of workers retired
    /// for good: the actions pinned to them that nothing serves fail at once.
    fn settle_pins(
        &mut self,
        now: Now,
        retired: &[ActionEnvironment],
        due: &[usize],
        out: &mut Effects,
    ) {
        let (mut scanned, regained) = self.workers.take_crossed();
        scanned.extend(retired.iter().cloned());
        for &id in due {
            scanned.extend(self.graces.name(id).cloned());
            self.graces.release(id);
        }
        scanned.extend(regained);
        let requeued = self.operations.take_requeued_pins();
        if scanned.is_empty() && requeued.is_empty() {
            return;
        }
        let grace = self.policy.worker_timeout;
        let mut failed: Vec<PinnedFailure> = Vec::new();
        let mut opened = FleetSet::EMPTY;
        for identity in &scanned {
            let keys: Vec<OperationKey> = self.operations.queued_pinned(identity).collect();
            let retired = retired.contains(identity);
            let mut earliest: Option<Tick> = None;
            for key in keys {
                opened |= self.refit_queued_pin(key, now);
                match self.examine_pin(key, identity, retired, now.tick, grace) {
                    PinState::Served => {}
                    PinState::Waiting(deadline) => {
                        earliest = Some(earliest.map_or(deadline, |old| old.min(deadline)));
                    }
                    PinState::Unserved(op) => failed.push(op),
                }
            }
            self.hold_grace(identity, earliest);
        }
        for key in requeued {
            let Some(identity) = self.operations.get(key).map(|op| op.environment.clone()) else {
                continue;
            };
            if scanned.contains(&identity) {
                continue;
            }
            opened |= self.refit_queued_pin(key, now);
            match self.examine_pin(key, &identity, false, now.tick, grace) {
                PinState::Served => {}
                PinState::Waiting(deadline) => {
                    if self.graces.id(&identity).is_none() {
                        self.hold_grace(&identity, Some(deadline));
                    }
                }
                PinState::Unserved(op) => failed.push(op),
            }
        }
        for failure in failed {
            self.fail_pinned(failure, now, out);
        }
        self.dispatch_fleets(opened, now, out);
    }

    /// Refits a pinned action that is still queued, so its candidates follow the fleets serving
    /// its rootfs now; one already placed again keeps the plan it was placed with.
    fn refit_queued_pin(&mut self, key: OperationKey, now: Now) -> FleetSet {
        if self
            .operations
            .get(key)
            .is_some_and(|op| op.stage == OperationStage::Queued)
        {
            self.refit_with_history(key, now)
        } else {
            FleetSet::EMPTY
        }
    }

    /// Arms the identity's grace timer at `deadline`, or disarms it when nothing waits.
    fn hold_grace(&mut self, identity: &ActionEnvironment, deadline: Option<Tick>) {
        if let Some(deadline) = deadline {
            let id = self.graces.acquire(identity);
            self.timers.arm(TimerSubject::Rootfs(id), deadline);
        } else if let Some(id) = self.graces.id(identity) {
            self.timers.disarm(TimerSubject::Rootfs(id));
            self.graces.release(id);
        }
    }

    fn fail_pinned(&mut self, failure: PinnedFailure, now: Now, out: &mut Effects) {
        let PinnedFailure {
            key,
            operation,
            environment,
            candidates,
        } = failure;
        let Some(queued_at) = self.operations.fail_queued(key, &mut self.queue) else {
            return;
        };
        if let Some(op) = self.operations.get(key) {
            Self::push_queue_wait_end(
                key,
                op.priority,
                None,
                queued_at,
                now,
                QueueEnd::Failed,
                out,
            );
        }
        let offered = Servable::new(&self.workers).offered(candidates);
        let event = PublishEvent::Failed {
            operation: key,
            failure: TerminalFailure::RootfsRetired {
                operation,
                environment,
                offered,
            },
        };
        self.cleanup_terminal_publish(&event);
        self.push_publish(event, out);
    }

    /// Whether the queued pinned action `key` is served, still within its grace, or must fail.
    /// It is served while any fleet it is admitted to serves its rootfs, whichever candidates
    /// learned demand narrowed it to: a refit moves it there (ADR-70).
    fn examine_pin(
        &mut self,
        key: OperationKey,
        identity: &ActionEnvironment,
        retired: bool,
        tick: Tick,
        grace: Duration,
    ) -> PinState {
        let served = !self.admitted(key).is_empty();
        let matching = self
            .profiles
            .get(&key)
            .map_or(FleetSet::EMPTY, |profile| profile.matching);
        let Some(op) = self.operations.get_mut(key) else {
            return PinState::Served;
        };
        if op.stage != OperationStage::Queued || served {
            op.unserved_since = None;
            return PinState::Served;
        }
        let since = *op.unserved_since.get_or_insert(tick);
        if retired || tick.saturating_duration_since(since) >= grace {
            return PinState::Unserved(PinnedFailure {
                key,
                operation: op.name.clone(),
                environment: identity.clone(),
                candidates: matching,
            });
        }
        PinState::Waiting(since + grace)
    }

    /// Fires all timers due at `now.tick` (ack timeouts, attempt deadlines, worker keepalive
    /// timeouts, and client-less expiries) and attempts placement for any requeued operations.
    pub fn on_timer(&mut self, now: Now, out: &mut Effects) {
        self.queue.advance_headroom(now.tick);
        let effects = sweep_timers(
            now,
            self.policy.actions.max_worker_loss_retries,
            self.policy.client_action_timeout,
            &mut self.timers,
            &mut self.attempts,
            &mut self.operations,
            &mut self.queue,
            &mut self.workers,
        );

        for (operation, attempt) in effects.finished_attempts {
            out.push(Effect::RecordAttempt { operation, attempt });
        }
        let mut affected_workers = Vec::new();
        for (reason, count) in BackfillStop::ALL
            .into_iter()
            .zip(effects.backfill_preemptions)
        {
            if count != 0 {
                out.push(Effect::BackfillPreemptions { reason, count });
            }
        }
        for kill in effects.kills {
            affected_workers.push(kill.worker);
            out.push(Effect::KillWorker {
                worker: kill.worker,
                attempt: kill.attempt_key,
                attempt_id: kill.attempt_id,
                reason: kill.reason,
            });
        }
        if !effects.timed_out_workers.is_empty() {
            for fleet in 0..self.workers.fleet_count() {
                self.fill_dispatch_slots(fleet, None, now, out);
            }
            // `place_requeued` below rescans every fleet, including those this refit changes.
            let _opened = self.refresh_local_capacity_observations(now);
        }
        for worker in effects.timed_out_workers {
            out.push(Effect::CloseWorker { worker });
        }
        for worker in effects.backfill_fences {
            self.fence_backfill_worker(now, worker, out);
        }
        for dropped in effects.dropped_operations {
            self.remove_profile(dropped.key);
            Self::push_queue_wait_end(
                dropped.key,
                dropped.priority,
                None,
                dropped.queued_at,
                now,
                QueueEnd::Dropped,
                out,
            );
        }
        for publish in effects.publish {
            self.cleanup_terminal_publish(&publish);
            self.push_publish(publish, out);
        }
        Self::report_backfill_requeues(effects.backfill_requeued, effects.backfill_wasted_cpu, out);
        self.place_requeued(effects.requeued_operations, now, out);
        self.settle_pins(now, &effects.retired_environments, &effects.rootfs_due, out);
        for worker in affected_workers {
            self.maybe_rehome_idle(worker, out);
        }
    }

    fn fence_backfill_worker(&mut self, now: Now, worker: WorkerKey, out: &mut Effects) {
        let Some(record) = self.workers.get(worker) else {
            return;
        };
        let fleet = record.fleet_name.clone();
        let instance = Arc::clone(&record.instance);
        let generations = self
            .workers
            .instance_state(record.fleet, &instance)
            .map_or_else(|| vec![worker], |state| state.generations.clone());
        if let Err(error) = self.cordons.replace(
            &fleet,
            &instance,
            ReplacementReason::BackfillFence,
            &mut self.workers,
        ) {
            out.push(Effect::BackfillFenceRefused { worker, error });
        }
        for key in generations {
            out.push(Effect::CloseWorker { worker: key });
            self.disconnect_worker(now, key, Disconnect::BackfillFence, out);
        }
    }

    fn report_backfill_requeues(
        requeued: impl IntoIterator<Item = OperationKey>,
        wasted: Duration,
        out: &mut Effects,
    ) {
        if !wasted.is_zero() {
            out.push(Effect::BackfillWastedCpu(wasted));
        }
        for operation in requeued {
            out.push(Effect::Requeued {
                operation,
                cause: RequeueCause::BackfillPreempted,
            });
            out.push(Effect::NotifyWatchers {
                operation,
                event: OperationUpdate::Preempted,
            });
        }
    }

    /// Returns the earliest armed monotonic deadline, or `None` when idle.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Tick> {
        let headroom = self
            .handoff
            .allows_dispatch()
            .then(|| self.queue.headroom_deadline())
            .flatten();
        self.timers
            .next_deadline()
            .into_iter()
            .chain(headroom)
            .min()
    }

    /// Drains how many queued entries the placement scans evaluated since the last collection
    /// and how each ended, per scan segment.
    pub fn take_scan_counts(
        &mut self,
    ) -> impl Iterator<Item = (crate::ScanSegment, crate::ScanCounts)> + use<> {
        [crate::ScanSegment::Head, crate::ScanSegment::Resume]
            .into_iter()
            .zip(self.queue.take_scan_counts())
    }

    /// Drains how many naturally exited attempts skipped CPU learning because they were starved
    /// below their assigned CPU reservation since the last collection.
    pub fn take_cpu_starved_samples(&mut self) -> u64 {
        self.attempts.take_cpu_starved_samples()
    }

    /// Drains per-tier headroom counters accumulated since the last collection, in dispatch order.
    pub fn take_headroom_events(
        &mut self,
    ) -> impl Iterator<Item = (crate::PriorityTier, crate::HeadroomEvents)> + use<> {
        crate::PriorityTier::DISPATCH_ORDER
            .into_iter()
            .zip(self.queue.take_headroom_events())
    }

    /// Sets or clears persistent physical drain intent for `(fleet, instance)` and synchronizes
    /// connected worker generations.
    ///
    /// Clearing drain intent (`draining == false`) is ignored once leadership handoff has started
    /// (`!handoff.allows_uncordon()`), and never clears a replacement cordon.
    ///
    /// # Errors
    ///
    /// Returns [`CordonError::UnknownFleet`] if `fleet` is not in the configured catalog.
    pub fn set_draining(
        &mut self,
        now: Now,
        fleet: &FleetName,
        instance: &InstanceId,
        draining: bool,
        out: &mut Effects,
    ) -> Result<(), CordonError> {
        if !draining && !self.handoff.allows_uncordon() {
            return Ok(());
        }
        let affected = self
            .cordons
            .set_draining(fleet, instance, draining, &mut self.workers)?;
        if !draining {
            for &worker in &affected {
                self.workers.reserve_dispatch_slot(worker);
            }
        }
        self.emit_draining_updates(&affected, out);
        if let Some(index) = self.workers.fleet_index(fleet) {
            self.fill_dispatch_slots(index, None, now, out);
        }
        for worker_key in affected {
            if self
                .workers
                .get(worker_key)
                .is_some_and(|worker| !worker.drain().is_draining())
            {
                self.dispatch_for_worker(worker_key, now, out);
            }
        }
        self.settle_pins(now, &[], &[], out);
        Ok(())
    }

    /// Retains physical cordons present in `census`, pruning entries absent longer than `grace`.
    ///
    /// `observed` is the tick `census` was taken at, which dates the absences; `now` is the
    /// scheduler's own clock, which dates the pinned actions' grace.
    pub fn retain_drains(
        &mut self,
        now: Now,
        observed: Tick,
        grace: Duration,
        census: &Census,
        out: &mut Effects,
    ) {
        let cleared = self
            .cordons
            .retain_drains(observed, grace, census, &mut self.workers);
        for worker in cleared {
            self.workers.reserve_dispatch_slot(worker);
            self.workers.exclude_from_dispatch(worker);
        }
        self.settle_pins(now, &[], &[], out);
    }

    /// Permanently drains a physical instance for replacement; the instance keeps the first
    /// reason it was cordoned for.
    ///
    /// # Errors
    /// Returns [`CordonError::UnknownFleet`] if the fleet is not configured.
    pub fn replace_instance(
        &mut self,
        now: Now,
        fleet: &FleetName,
        instance: &InstanceId,
        reason: ReplacementReason,
        out: &mut Effects,
    ) -> Result<(), CordonError> {
        let affected = self
            .cordons
            .replace(fleet, instance, reason, &mut self.workers)?;
        self.emit_draining_updates(&affected, out);
        self.settle_pins(now, &[], &[], out);
        Ok(())
    }

    /// Atomically cordons the old instance and gives its dispatch slot to the ready standby.
    ///
    /// # Errors
    /// Returns a cordon error if the fleet or the observed standby is no longer usable.
    pub fn swap_instance(
        &mut self,
        now: Now,
        fleet: &FleetName,
        instance: &InstanceId,
        standby: &gang_types::WorkerId,
        out: &mut Effects,
    ) -> Result<(), CordonError> {
        if !self.handoff.allows_uncordon() {
            return Err(CordonError::ReplacementUnavailable {
                worker: standby.clone(),
            });
        }
        let key = self
            .workers
            .lookup_id(standby)
            .and_then(|key| {
                self.workers
                    .get(key)
                    .filter(|worker| {
                        worker.fleet_name == *fleet
                            && worker.instance.as_ref() != instance
                            && worker.drain().is_standby()
                            && worker.drain().can_take_slot()
                            && !worker.drain().is_paused()
                            && !worker.has_disk_hold()
                    })
                    .map(|worker| (key, worker.fleet))
            })
            .ok_or_else(|| CordonError::ReplacementUnavailable {
                worker: standby.clone(),
            })?;
        self.replace_instance(now, fleet, instance, ReplacementReason::Rollout, out)?;
        self.fill_dispatch_slots(key.1, Some(key.0), now, out);
        self.settle_pins(now, &[], &[], out);
        Ok(())
    }

    /// Begins or refreshes cooperative leadership handoff (`ADR-59`), freezing dispatch and
    /// registration, draining all connected workers, filling `into`, and emitting `RehomeWorker`
    /// for idle or deadline-expired workers.
    ///
    /// # Errors
    ///
    /// Returns [`HandOffError::MissingAttemptDeadline`] if a worker holds inflight attempts with no
    /// corresponding dispatch deadline.
    pub fn hand_off(
        &mut self,
        now: Now,
        public_complete: bool,
        into: &mut ControllerDrain,
        out: &mut Effects,
    ) -> Result<(), HandOffError> {
        self.handoff.hand_off(
            now.wall,
            &mut self.workers,
            public_complete,
            |worker| self.attempts.latest_attempt_deadline(worker),
            into,
            &mut self.handoff_scratch,
        )?;
        for &worker in &self.handoff_scratch.drain_workers {
            out.push(Effect::SetWorkerDraining {
                worker,
                draining: true,
            });
        }
        for &directive in &self.handoff_scratch.rehome {
            out.push(Effect::RehomeWorker {
                worker: directive.worker,
                reason: directive.reason,
            });
        }
        self.settle_pins(now, &[], &[], out);
        Ok(())
    }

    /// Projects current scheduler state into `into`, reusing its buffers (`§5.9`).
    pub fn snapshot(&mut self, now: Now, into: &mut SchedulerSnapshot) {
        let (durations, rates) = self.learned.durations_and_rates_mut();
        fill_snapshot(
            now,
            &self.operations,
            &self.queue,
            &self.workers,
            &self.cordons,
            &self.attempts,
            &self.capacity,
            durations,
            rates,
            into,
        );
    }

    /// Projects running and queued actions bounded by `limits` into `into`, reusing its buffers
    /// (`§5.9`).
    pub fn actions(&self, limits: ListingLimits, into: &mut ActionsView) {
        fill_actions(
            limits,
            &self.operations,
            &self.queue,
            &self.attempts,
            &self.workers,
            into,
        );
    }

    /// Returns the maximum encoded byte size of one persisted [`LearnedHistory`] record.
    #[must_use]
    pub fn learned_history_byte_limit(&self) -> NonZeroUsize {
        self.learned.byte_limit()
    }

    /// Appends and forgets the learned histories that changed since the previous call or
    /// restore: each key once, carrying its latest state (`§5.6`).
    pub fn learned_history_changes(&mut self, now: Timestamp, into: &mut Vec<LearnedChange>) {
        self.learned.drain_changes(now, into);
    }

    /// Restores compatible live learned resource and duration histories (`§5.6`). Returns how
    /// many live resource records could not be decoded and were discarded.
    ///
    /// # Errors
    ///
    /// Returns [`SketchError`] if the resource sketch refuses the validated batch.
    pub fn restore_learned_history(
        &mut self,
        now: Timestamp,
        records: &[LearnedHistory],
    ) -> Result<usize, SketchError> {
        self.learned.restore(now, records)
    }

    /// Recomputes local observed fleet physical capacities from connected workers, refitting the
    /// live operations the change affects, and returns the fleets whose queues a refit changed;
    /// the caller rescans them.
    fn refresh_local_capacity_observations(&mut self, now: Now) -> FleetSet {
        let changed = self.capacity.refresh_local(&self.workers);
        self.refit_affected(changed, now)
    }

    /// Returns a shared reference to the [`Learned`] state bundle.
    #[must_use]
    pub const fn learned(&self) -> &Learned {
        &self.learned
    }

    /// Consumes this [`Scheduler`] term and returns its [`Learned`] state for post-drain
    /// persistence (`§6.1`).
    #[must_use]
    pub fn into_learned(self) -> Learned {
        self.learned
    }

    fn refresh_worker_liveness(&mut self, now: Now, worker: WorkerKey) {
        if let Some(record) = self.workers.get_mut(worker) {
            record.last_seen = now;
        }
        self.timers.arm(
            TimerSubject::Worker(worker),
            now.tick + self.policy.worker_timeout,
        );
    }

    fn owns_attempt(&self, worker: WorkerKey, attempt_id: &AttemptId) -> Option<AttemptKey> {
        let key = self.attempts.lookup_id(attempt_id)?;
        let attempt = self.attempts.get(key)?;
        (attempt.worker == worker).then_some(key)
    }

    fn handle_accept(
        &mut self,
        now: Now,
        worker: WorkerKey,
        attempt_id: &AttemptId,
        out: &mut Effects,
    ) {
        if self.owns_attempt(worker, attempt_id).is_none() {
            return;
        }
        if let AcceptOutcome::Accepted {
            attempt_key,
            publish,
        } = self.attempts.on_accept(attempt_id, now, &self.operations)
        {
            self.timers.disarm(TimerSubject::Ack(attempt_key));
            if let Some(event) = publish {
                self.push_publish(event, out);
            }
        }
    }

    fn handle_decline(
        &mut self,
        now: Now,
        worker: WorkerKey,
        attempt_id: &AttemptId,
        reason: DeclineReason,
        out: &mut Effects,
    ) {
        let Some(attempt_key) = self.owns_attempt(worker, attempt_id) else {
            return;
        };
        let speculative = self.attempt_has_backfill(attempt_key);
        match self.attempts.on_decline(
            attempt_id,
            reason,
            now,
            &mut self.operations,
            &mut self.queue,
            &mut self.workers,
        ) {
            DeclineOutcome::Requeued {
                attempt_key,
                operation,
                preempted,
                ..
            } => {
                self.timers.disarm_attempt(attempt_key);
                out.push(Effect::Requeued {
                    operation,
                    cause: if preempted {
                        RequeueCause::BackfillPreempted
                    } else {
                        RequeueCause::Decline(reason)
                    },
                });
                out.push(Effect::NotifyWatchers {
                    operation,
                    event: if preempted {
                        OperationUpdate::Preempted
                    } else {
                        OperationUpdate::Queued
                    },
                });
            }
            DeclineOutcome::DroppedTerminal { attempt_key, .. } => {
                self.timers.disarm_attempt(attempt_key);
            }
            DeclineOutcome::Ignored => {}
        }
        self.redispatch_after_attempt(now, worker, speculative, out);
    }

    fn handle_executed(
        &mut self,
        now: Now,
        worker: WorkerKey,
        executed: &WorkerExecuted,
        out: &mut Effects,
    ) {
        let Some(attempt_key) = self.owns_attempt(worker, &executed.attempt_id) else {
            return;
        };
        let Some(op_key) = self.attempts.get(attempt_key).map(|a| a.operation) else {
            return;
        };
        let running = self.live_bound(attempt_key);
        let fallback = fallback_profile();
        let profile = self.profiles.get(&op_key).unwrap_or(&fallback);
        let history_key = profile.history.key().cloned();
        let report = ExecutedReport {
            attempt_id: &executed.attempt_id,
            now,
            usage: executed.usage,
            termination: executed.termination,
            side_channel_memory_failure: executed.side_channel_memory_failure,
            profile,
        };

        let outcome = self.attempts.on_executed(
            &report,
            &self.policy.actions,
            &self.capacity,
            self.learned.histories_mut().resource_mut(),
            &mut self.operations,
            &mut self.queue,
            &mut self.workers,
        );

        match outcome {
            ExecutedOutcome::AwaitingCompletion { .. }
            | ExecutedOutcome::ReleasedComputeOnly { .. } => {}
            ExecutedOutcome::EscalatedRequeue { operation, .. } => {
                self.follow_escalation(operation, now);
                self.record_attempt_end(
                    attempt_key,
                    now,
                    gang_spi::AttemptOutcome::ResourceLimit,
                    out,
                );
                out.push(Effect::Requeued {
                    operation,
                    cause: RequeueCause::Escalation,
                });
                out.push(Effect::NotifyWatchers {
                    operation,
                    event: OperationUpdate::Queued,
                });
            }
            ExecutedOutcome::Failed {
                operation, publish, ..
            } => {
                let outcome = if executed.termination == Termination::DeadlineExceeded {
                    gang_spi::AttemptOutcome::Deadline
                } else {
                    gang_spi::AttemptOutcome::ResourceLimit
                };
                self.record_attempt_end(attempt_key, now, outcome, out);
                self.timers.disarm(TimerSubject::ClientLess(operation));
                self.remove_profile(operation);
                self.push_publish(publish, out);
            }
            ExecutedOutcome::Ignored => return,
        }

        // `dispatch_pending` below rescans every fleet these refits change.
        if !executed.usage.wall_time.is_zero()
            && let Some(key) = history_key
        {
            let _opened = self.refit_siblings_of(&key, now, Some(op_key));
        } else {
            let _opened = self.refit_live_changes(running, now);
        }
        self.timers.disarm(TimerSubject::Ack(attempt_key));
        if !self
            .attempts
            .get(attempt_key)
            .is_some_and(crate::Attempt::backfill_preempted)
            && let Some(deadline) = self.attempts.start_completion_timeout(
                attempt_key,
                now,
                self.policy.completion_timeout,
            )
        {
            self.timers
                .arm(TimerSubject::AttemptDeadline(attempt_key), deadline);
        }
        self.dispatch_pending(now, out);
        self.maybe_rehome_idle(worker, out);
    }

    fn record_attempt_end(
        &self,
        key: AttemptKey,
        now: Now,
        outcome: gang_spi::AttemptOutcome,
        out: &mut Effects,
    ) {
        if let Some(worker) = self
            .attempts
            .get(key)
            .and_then(|attempt| self.workers.get(attempt.worker))
            && let Some((operation, attempt)) = self
                .attempts
                .attribution(key, &worker.id, now.wall, outcome)
        {
            out.push(Effect::RecordAttempt { operation, attempt });
        }
    }

    fn handle_completed(
        &mut self,
        now: Now,
        worker: WorkerKey,
        completed: WorkerCompleted,
        out: &mut Effects,
    ) {
        let Some(attempt_key) = self.owns_attempt(worker, &completed.attempt_id) else {
            return;
        };
        let Some(attempt) = self.attempts.get(attempt_key) else {
            return;
        };
        let started_at = attempt.accepted_at.unwrap_or(attempt.dispatched_at).wall;
        let speculative = attempt.backfill_lease().is_some() || attempt.backfill_preempted();
        let execution_timestamps = completed.execution_timestamps;
        let outcome = self.complete_attempt(now, attempt.operation, completed);

        match outcome {
            CompletedOutcome::Completed {
                attempt_key,
                operation,
                worker,
                publish,
            } => {
                self.finish_completed_attempt(attempt_key, operation, publish, out);
                self.record_completed_observation(
                    operation,
                    worker,
                    started_at,
                    now.wall,
                    execution_timestamps,
                    out,
                );
            }
            CompletedOutcome::GenericRetry {
                attempt_key,
                operation,
                ..
            } => {
                self.timers.disarm_attempt(attempt_key);
                out.push(Effect::Requeued {
                    operation,
                    cause: RequeueCause::Retry,
                });
                out.push(Effect::NotifyWatchers {
                    operation,
                    event: OperationUpdate::Queued,
                });
            }
            CompletedOutcome::EscalatedRequeue {
                attempt_key,
                operation,
            } => {
                self.follow_escalation(operation, now);
                self.timers.disarm_attempt(attempt_key);
                out.push(Effect::Requeued {
                    operation,
                    cause: RequeueCause::Escalation,
                });
                out.push(Effect::NotifyWatchers {
                    operation,
                    event: OperationUpdate::Queued,
                });
            }
            CompletedOutcome::BackfillPreempted {
                attempt_key,
                operation,
                requeued,
                wasted_cpu,
                ..
            } => {
                self.timers.disarm_attempt(attempt_key);
                Self::report_backfill_requeues(
                    requeued.then_some(operation),
                    wasted_cpu.unwrap_or_default(),
                    out,
                );
            }
            CompletedOutcome::Failed {
                attempt_key,
                operation,
                publish,
                ..
            } => {
                self.finish_completed_attempt(attempt_key, operation, publish, out);
            }
            CompletedOutcome::ReleasedDiskOnly { attempt_key, .. } => {
                self.timers.disarm_attempt(attempt_key);
            }
            CompletedOutcome::Ignored => return,
        }

        self.redispatch_after_attempt(now, worker, speculative, out);
    }

    fn complete_attempt(
        &mut self,
        now: Now,
        operation: OperationKey,
        completed: WorkerCompleted,
    ) -> CompletedOutcome {
        let fallback = fallback_profile();
        let profile = self.profiles.get(&operation).unwrap_or(&fallback);
        let (durations, rates) = self.learned.durations_and_rates_mut();
        self.attempts.on_completed(
            CompletedReport {
                attempt_id: &completed.attempt_id,
                now,
                status: completed.status,
                profile,
                execution_timestamps: completed.execution_timestamps,
            },
            &self.policy.actions,
            &self.capacity,
            &mut self.operations,
            &mut self.queue,
            &mut self.workers,
            durations,
            rates,
        )
    }

    fn record_completed_observation(
        &self,
        operation: OperationKey,
        worker: WorkerKey,
        started_at: Timestamp,
        completed_at: Timestamp,
        execution_timestamps: Option<(Timestamp, Timestamp)>,
        out: &mut Effects,
    ) {
        if let Some((op, record)) = self.operations.get(operation).zip(self.workers.get(worker)) {
            out.push(Effect::RecordObservation(CompletedObservation {
                operation,
                operation_name: op.name.clone(),
                action_digest: op.action_digest,
                worker,
                worker_id: record.id.clone(),
                build: op.build,
                target: op.target.clone(),
                mnemonic: op.mnemonic.clone(),
                queued_at: op.queued_since.wall,
                started_at,
                completed_at,
                execution_timestamps,
            }));
        }
    }

    fn redispatch_after_attempt(
        &mut self,
        now: Now,
        worker: WorkerKey,
        speculative: bool,
        out: &mut Effects,
    ) {
        if speculative {
            self.sync_backfill_worker(worker, now);
        }
        self.dispatch_pending(now, out);
        self.maybe_rehome_idle(worker, out);
    }

    fn finish_completed_attempt(
        &mut self,
        attempt: AttemptKey,
        operation: OperationKey,
        publish: PublishEvent,
        out: &mut Effects,
    ) {
        self.timers.disarm_attempt(attempt);
        self.timers.disarm(TimerSubject::ClientLess(operation));
        self.remove_profile(operation);
        self.push_publish(publish, out);
    }

    fn place_requeued(&mut self, requeued: Vec<OperationKey>, now: Now, out: &mut Effects) {
        for op_key in requeued {
            out.push(Effect::Requeued {
                operation: op_key,
                cause: RequeueCause::WorkerLoss,
            });
            out.push(Effect::NotifyWatchers {
                operation: op_key,
                event: OperationUpdate::Queued,
            });
        }
        self.dispatch_pending(now, out);
    }

    fn dispatch_pending(&mut self, now: Now, out: &mut Effects) {
        self.dispatch_fleets(0..self.queue.fleet_count(), now, out);
    }

    /// Scans `fleets` for placements, refreshing headroom holds first and flushing the backfill
    /// workers whose holds were released.
    fn dispatch_fleets(
        &mut self,
        fleets: impl IntoIterator<Item = usize>,
        now: Now,
        out: &mut Effects,
    ) {
        if !self.handoff.allows_dispatch() {
            self.flush_released_backfills(now);
            return;
        }
        self.queue.advance_headroom(now.tick);
        let mut batch = std::mem::take(&mut self.placement_scratch);
        for fleet in fleets {
            self.scan_placement(now, ScanTarget::Fleet(fleet), &mut batch);
            for assignment in batch.drain(..) {
                let _ = self.commit_placed_assignment(assignment, now, out);
            }
            self.flush_released_backfills(now);
        }
        self.flush_released_backfills(now);
        self.placement_scratch = batch;
        self.flush_pending_transitions(out);
        self.evaluate_unreasoned(now, out);
    }

    /// Evaluates against every candidate fleet each queued operation whose reason was voided,
    /// which places it or records why it cannot be placed. Whatever voids a reason (a promotion,
    /// a refit, a requeue) owes the operation this, whether the scan that follows reaches it or
    /// not.
    fn evaluate_unreasoned(&mut self, now: Now, out: &mut Effects) {
        for key in self.queue.take_unreasoned() {
            let owed = self.operations.get(key).is_some_and(|op| {
                op.stage == crate::operations::OperationStage::Queued
                    && self.queue.pending_block(op).is_none()
            });
            if owed {
                self.try_place_operation(key, now, out);
            }
        }
    }

    fn try_place_operation(&mut self, op_key: OperationKey, now: Now, out: &mut Effects) -> bool {
        if !self.handoff.allows_dispatch() {
            return false;
        }
        self.queue.advance_headroom(now.tick);
        let mut backfill = Backfill::new(
            now,
            self.policy.attempt_budget,
            self.policy.actions.headroom.overdue_horizon.get(),
            &self.attempts,
            self.learned.histories_mut().durations_mut(),
            &mut self.release_schedules,
        );
        let assignment = place_with_backfill(
            op_key,
            &mut self.operations,
            &mut self.queue,
            &mut self.workers,
            Some(&mut backfill),
        );
        let assigned = assignment
            .is_some_and(|assignment| self.commit_placed_assignment(assignment, now, out));
        self.flush_released_backfills(now);
        self.flush_pending_transitions(out);
        assigned
    }

    fn dispatch_for_worker(&mut self, worker_key: WorkerKey, now: Now, out: &mut Effects) {
        if !self.handoff.allows_dispatch() {
            return;
        }
        self.queue.advance_headroom(now.tick);
        let mut batch = std::mem::take(&mut self.placement_scratch);
        self.scan_placement(now, ScanTarget::Worker(worker_key), &mut batch);
        for assignment in batch.drain(..) {
            let _ = self.commit_placed_assignment(assignment, now, out);
        }
        self.flush_released_backfills(now);
        self.placement_scratch = batch;
        self.flush_pending_transitions(out);
        self.evaluate_unreasoned(now, out);
    }

    fn attempt_has_backfill(&self, key: AttemptKey) -> bool {
        self.attempts.get(key).is_some_and(|attempt| {
            attempt.backfill_lease().is_some() || attempt.backfill_preempted()
        })
    }

    fn flush_released_backfills(&mut self, now: Now) {
        while let Some(worker) = self.queue.take_released_backfill() {
            self.sync_backfill_worker(worker, now);
        }
    }

    fn sync_backfill_worker(&mut self, worker: WorkerKey, now: Now) {
        let Some(record) = self.workers.get(worker) else {
            return;
        };
        let fleet = record.fleet;
        let holder = self.queue.holder_of(fleet, worker);
        let attempts = self.attempts.worker_attempts(worker);
        let inherited = attempts
            .iter()
            .filter_map(|&key| self.attempts.get(key)?.backfill_lease())
            .map(|lease| lease.shadow)
            .max();
        let successor = holder.zip(inherited).map(|(head, inherited)| {
            let bound = self
                .queue
                .backfill_lease_bound(fleet, head)
                .unwrap_or_else(|| {
                    let mut backfill = Backfill::new(
                        now,
                        self.policy.attempt_budget,
                        self.policy.actions.headroom.overdue_horizon.get(),
                        &self.attempts,
                        self.learned.histories_mut().durations_mut(),
                        &mut self.release_schedules,
                    );
                    if let Some(shadow) = backfill
                        .projected_start(&self.operations, head, worker, record)
                        .and_then(ProjectedFit::shadow)
                    {
                        self.queue.record_backfill_shadow(fleet, head, shadow);
                        shadow
                    } else {
                        self.queue.record_inherited_backfill(fleet, head, inherited);
                        inherited
                    }
                });
            BackfillLease {
                holder: head.key,
                shadow: bound,
            }
        });
        if let Some(head) = holder
            && inherited.is_none()
            && !attempts.iter().any(|&key| {
                self.attempts
                    .get(key)
                    .is_some_and(crate::Attempt::backfill_preempted)
            })
        {
            self.queue.retire_backfill_shadow(fleet, head);
        }
        for index in 0..attempts.len() {
            let key = self.attempts.worker_attempts(worker)[index];
            let Some(existing) = self
                .attempts
                .get(key)
                .and_then(crate::Attempt::backfill_lease)
            else {
                continue;
            };
            let updated = successor.map(|lease| BackfillLease {
                shadow: existing.shadow.min(lease.shadow),
                ..lease
            });
            if updated == Some(existing) {
                continue;
            }
            self.attempts.set_backfill_lease(key, updated);
            if let Some(lease) = updated {
                self.timers.arm(TimerSubject::Backfill(key), lease.shadow);
            } else {
                self.timers.disarm(TimerSubject::Backfill(key));
            }
        }
    }

    fn scan_placement(&mut self, now: Now, target: ScanTarget, batch: &mut Vec<PlacedAssignment>) {
        let mut backfill = Backfill::new(
            now,
            self.policy.attempt_budget,
            self.policy.actions.headroom.overdue_horizon.get(),
            &self.attempts,
            self.learned.histories_mut().durations_mut(),
            &mut self.release_schedules,
        );
        scan_queue(
            target,
            self.policy.dispatch_scan_limit,
            &mut self.operations,
            &mut self.queue,
            &mut self.workers,
            batch,
            Some(&mut backfill),
        );
    }

    fn commit_placed_assignment(
        &mut self,
        assignment: PlacedAssignment,
        now: Now,
        out: &mut Effects,
    ) -> bool {
        let attempt_id = self.next_attempt_id();
        let Some(attempt_key) = self.attempts.dispatch(
            assignment,
            attempt_id.clone(),
            now,
            self.policy.dispatch_ack_timeout,
            self.policy.attempt_budget,
        ) else {
            let _ = self.workers.on_attempt_aborted(
                assignment.worker,
                assignment.reservation,
                crate::qos::classify(assignment.priority),
                assignment.guaranteed,
                assignment.assign_seq,
            );
            let _ = self
                .operations
                .requeue(assignment.operation, now, &mut self.queue);
            out.push(Effect::Requeued {
                operation: assignment.operation,
                cause: RequeueCause::DispatchAborted,
            });
            return false;
        };

        let Some(attempt) = self.attempts.get(attempt_key) else {
            return false;
        };
        let ack_deadline = attempt.ack_deadline;
        let attempt_deadline = attempt.attempt_deadline;
        let deadline_wall = attempt.deadline_wall;
        self.timers
            .arm_attempt(attempt_key, ack_deadline, attempt_deadline);
        if let Some(BackfillKind::Speculative { shadow, .. }) = assignment.backfill {
            self.timers.arm(TimerSubject::Backfill(attempt_key), shadow);
        }
        if let Some((wait, overrun)) = assignment.backfill_head_timing {
            out.push(Effect::BackfillHeadStarted { wait, overrun });
        }

        let fleet = self
            .workers
            .get(assignment.worker)
            .map(|worker| worker.fleet);
        Self::push_queue_wait_end(
            assignment.operation,
            assignment.priority,
            fleet,
            assignment.queued_at,
            now,
            QueueEnd::Dispatched,
            out,
        );
        out.push(Effect::AssignWorker {
            worker: assignment.worker,
            attempt: attempt_key,
            attempt_id,
            operation: assignment.operation,
            cpu_weight: assignment.cpu_weight,
            priority: assignment.priority,
            guaranteed: assignment.guaranteed,
            assign_seq: assignment.assign_seq,
            reservation: assignment.reservation,
            deadline: attempt_deadline,
            deadline_wall,
            backfill: assignment.backfill,
            segment: assignment.segment,
        });
        true
    }

    fn next_attempt_id(&mut self) -> AttemptId {
        let seq = self.next_attempt_seq;
        self.next_attempt_seq = self.next_attempt_seq.saturating_add(1);
        let mut bytes = [0_u8; 16];
        bytes[..8].copy_from_slice(&self.policy.attempt_seed.to_be_bytes());
        bytes[8..].copy_from_slice(&seq.to_be_bytes());
        AttemptId::from_random_bytes(bytes)
    }

    fn emit_draining_updates(&self, affected: &[WorkerKey], out: &mut Effects) {
        for &worker_key in affected {
            if let Some(worker) = self.workers.get(worker_key) {
                out.push(Effect::SetWorkerDraining {
                    worker: worker_key,
                    draining: worker.drain().is_draining(),
                });
            }
        }
    }

    fn maybe_rehome_idle(&self, worker: WorkerKey, out: &mut Effects) {
        if !self.handoff.is_active() {
            return;
        }
        let has_non_terminal = !self.attempts.worker_attempts(worker).is_empty();
        if let Some(directive) =
            self.handoff
                .check_idle_rehome(worker, &self.workers, has_non_terminal)
        {
            out.push(Effect::RehomeWorker {
                worker: directive.worker,
                reason: directive.reason,
            });
        }
    }

    /// Reports the end of `operation`'s wait in the queue, which began at `queued_at`. An
    /// operation leaves the queue by dispatch, cancellation, being dropped, or failing while it
    /// waits because it can never be placed (a retired rootfs pin); every other failure happens
    /// to an attempt, which a worker has taken.
    fn push_queue_wait_end(
        operation: OperationKey,
        priority: i32,
        fleet: Option<usize>,
        queued_at: Now,
        now: Now,
        end: QueueEnd,
        out: &mut Effects,
    ) {
        out.push(Effect::QueueWaitEnded {
            operation,
            tier: crate::PriorityTier::from_priority(priority),
            fleet,
            elapsed: now.tick.saturating_duration_since(queued_at.tick),
            wait: Phase::reported(queued_at.wall, now.wall),
            end,
        });
    }

    fn flush_pending_transitions(&mut self, out: &mut Effects) {
        for (operation, block) in self.queue.take_pending_transitions() {
            // An operation placed later in the same pass has left the queue: its reason is moot.
            if self
                .operations
                .get(operation)
                .is_none_or(|op| op.stage != crate::operations::OperationStage::Queued)
            {
                continue;
            }
            out.push(Effect::PendingReason {
                operation,
                reason: block.label(),
                holder: match block {
                    crate::pending::Block::HeldBy { head, .. } => Some(head.key),
                    _ => None,
                },
            });
        }
    }

    /// The client's original resource floors of a live operation.
    #[must_use]
    pub fn client_floors(&self, key: OperationKey) -> Option<ClientFloors> {
        self.profiles.get(&key).map(|profile| profile.floors)
    }

    fn cleanup_terminal_publish(&mut self, publish: &PublishEvent) {
        match publish {
            PublishEvent::Failed { operation, .. }
            | PublishEvent::Cancelled { operation, .. }
            | PublishEvent::Completed { operation } => {
                self.timers.disarm(TimerSubject::ClientLess(*operation));
                self.remove_profile(*operation);
            }
            PublishEvent::Executing { .. } => {}
        }
    }

    #[allow(
        clippy::unused_self,
        reason = "kept as a helper on Scheduler for uniform effect emission"
    )]
    fn push_publish(&self, event: PublishEvent, out: &mut Effects) {
        let (operation, update) = OperationUpdate::from_publish(event);
        out.push(Effect::NotifyWatchers {
            operation,
            event: update,
        });
    }
}

const fn fallback_profile() -> ActionProfile {
    ActionProfile {
        history: HistoryKeys::NONE,
        floors: ClientFloors {
            cpu_millicores: None,
            memory_kb: None,
            disk_kb: None,
        },
        requested: ActionResources {
            cpu_millicores: 0,
            memory: Bytes::new(0),
            disk: Bytes::new(0),
        },
        cpu_demand: None,
        cpu_before_memory_fit: 0,
        fitted_fleet: 0,
        matching: FleetSet::EMPTY,
        memory_demand: MemoryDemand { kb: 0 },
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::num::{NonZeroU32, NonZeroU64};
    use std::sync::Arc;

    use crate::{CancelCause, RequeueCause};
    use gang_types::{
        BuildId, CpuWeight, Digest, FleetActionPolicy, FleetProperties, InstanceType, Isa,
        Mnemonic, NonZeroBytes, Refusal, Resources, SourceId, TargetLabel, property,
    };

    use super::*;
    use gang_spi::{BuildWaiting, KillReason};

    use crate::attempts::{TerminalFailure, WorkerFailure, WorkerFailureCode};
    use crate::escalation::{EscalationFailureReason, KillCause, KillResource};
    use crate::handoff::RehomeReason;
    use crate::operations::OperationStage;
    use crate::workers::DrainSources;

    fn now(secs: u64) -> Now {
        Now {
            tick: Tick::from_elapsed(Duration::from_secs(secs)),
            wall: Timestamp::from_unix_millis(secs * 1_000),
        }
    }

    fn fleet_props(name: &str, mem_gib: u64, mem_cap_gib: Option<u64>) -> FleetProperties {
        let mut actions = FleetActionPolicy::default();
        actions.resources.memory = mem_cap_gib.map(NonZeroBytes::gib);
        FleetProperties::new(
            &FleetName::try_new(name).expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("env"),
            Resources {
                vcpus: 8,
                memory: Bytes::gib(mem_gib),
                disk: Bytes::gib(100),
            },
            &actions,
            std::iter::empty(),
        )
    }

    fn two_fleet_catalog() -> FleetCatalog {
        FleetCatalog::try_new(vec![
            fleet_props("small", 8, None),
            fleet_props("large", 32, None),
        ])
        .expect("catalog")
    }

    fn default_policy() -> SchedulerPolicy {
        let mut actions = ActionsConfig::default();
        actions.cold_start.cpu_millicores = NonZeroU32::new(4_000).expect("4000");
        actions.cold_start.memory = gang_config::WholeKib::from_units(4 * 1024 * 1024);
        actions.cold_start.disk = gang_config::WholeKib::from_units(10 * 1024 * 1024);
        SchedulerPolicy {
            actions,
            expected_gang_version: "0.3.9".to_owned(),
            ..SchedulerPolicy::default()
        }
    }

    fn make_scheduler(cat: &FleetCatalog, policy: SchedulerPolicy) -> Scheduler {
        let learned = Learned::new(&policy.actions, &policy.scaling, cat.len()).expect("learned");
        Scheduler::new(policy, cat, learned).expect("scheduler")
    }

    fn worker_reg(
        fleet: &str,
        instance: &str,
        seed: u8,
        cpu_millicores: u64,
        mem_gib: u64,
        disk_gib: u64,
    ) -> WorkerRegistration {
        WorkerRegistration {
            effective_max_inflight: None,
            instance: Arc::new(InstanceId::try_new(instance).expect("instance")),
            instance_type: None,
            fleet: FleetName::try_new(fleet).expect("fleet"),
            gang_version: "0.3.9".to_owned(),
            properties: BTreeMap::new(),
            capacity: ActionResources {
                cpu_millicores,
                memory: Bytes::gib(mem_gib),
                disk: Bytes::gib(disk_gib),
            },
            ceilings: ActionResources {
                cpu_millicores: cpu_millicores / 2,
                memory: Bytes::gib(mem_gib),
                disk: Bytes::gib(disk_gib),
            },
            max_inflight: None,
            single_use: false,
            environment: Some("host:test".parse().expect("env")),
            uuid_bytes: [seed; 16],
        }
    }

    fn pinned_req(name: &str, pin: &str) -> AdmissionRequest {
        let mut request = exec_req(name, name.as_bytes(), 100);
        request
            .platform_properties
            .insert(property::ACTION_ENVIRONMENT.to_owned(), pin.to_owned());
        request
    }

    fn worker_on_rootfs(
        fleet: &str,
        instance: &str,
        seed: u8,
        environment: &str,
    ) -> WorkerRegistration {
        let mut registration = worker_reg(fleet, instance, seed, 8_000, 16, 20);
        registration.environment = Some(environment.parse().expect("identity"));
        registration
    }

    /// Fleets whose configured identity is `host:test`: a rollout has left `a-old` on `host:old`.
    /// The old worker sorts first, so a dispatch that ignores the pin would pick it.
    fn rollout_scheduler() -> (Scheduler, WorkerKey, WorkerKey) {
        let catalog = two_fleet_catalog();
        let mut scheduler = make_scheduler(&catalog, default_policy());
        let mut effects = Effects::new();
        let old = scheduler
            .register(
                now(0),
                worker_on_rootfs("small", "a-old", 1, "host:old"),
                &mut effects,
            )
            .expect("old");
        let current = scheduler
            .register(
                now(0),
                worker_on_rootfs("small", "b-current", 2, "host:test"),
                &mut effects,
            )
            .expect("current");
        (scheduler, old, current)
    }

    #[test]
    fn pinned_actions_reach_only_the_worker_that_reports_their_rootfs() {
        let (mut scheduler, old, current) = rollout_scheduler();
        for (name, pin, expected) in [
            ("operations/a", "host:test", current),
            ("operations/b", "host:old", old),
        ] {
            let mut effects = Effects::new();
            scheduler
                .execute(now(1), pinned_req(name, pin), &mut effects)
                .expect("admitted");
            assert_eq!(
                extract_assign(&effects).expect("assigned").0,
                expected,
                "{pin}"
            );
        }
    }

    #[test]
    fn a_pin_is_refused_once_no_worker_reports_it_and_no_fleet_runs_it() {
        let (mut scheduler, old, _) = rollout_scheduler();
        let mut effects = Effects::new();
        scheduler
            .execute(
                now(1),
                pinned_req("operations/served", "host:old"),
                &mut effects,
            )
            .expect("an old rootfs is served while a worker reports it");
        scheduler.on_worker_lost(now(2), old, &mut effects);
        let refused = scheduler
            .execute(
                now(3),
                pinned_req("operations/late", "host:old"),
                &mut effects,
            )
            .expect_err("nothing serves host:old any more");
        assert!(
            matches!(
                refused,
                ExecuteError::Admission(AdmissionError::Refused(Refusal::Environment { .. }))
            ),
            "{refused}"
        );
    }

    fn arm_fleets() -> FleetCatalog {
        let fleet = |name: &str, isa| {
            FleetProperties::new(
                &FleetName::try_new(name).expect("fleet"),
                isa,
                &"bwrap",
                &"host:test".parse().expect("env"),
                Resources {
                    vcpus: 8,
                    memory: Bytes::gib(16),
                    disk: Bytes::gib(100),
                },
                &FleetActionPolicy::default(),
                std::iter::empty(),
            )
        };
        FleetCatalog::try_new(vec![fleet("x86", Isa::X86_64), fleet("arm", Isa::Aarch64)])
            .expect("catalog")
    }

    #[test]
    fn a_pin_served_only_by_another_isa_is_refused_for_the_isa_requested() {
        let catalog = arm_fleets();
        let mut scheduler = make_scheduler(&catalog, default_policy());
        let mut effects = Effects::new();
        scheduler
            .register(
                now(0),
                worker_on_rootfs("x86", "x86-old", 1, "host:old"),
                &mut effects,
            )
            .expect("x86 worker on the old rootfs");
        let mut request = pinned_req("operations/arm", "host:old");
        request
            .platform_properties
            .insert(property::ISA.to_owned(), "aarch64".to_owned());
        let refused = scheduler
            .execute(now(1), request, &mut effects)
            .expect_err("only x86 serves host:old");
        assert!(
            matches!(
                refused,
                ExecuteError::Admission(AdmissionError::Refused(Refusal::Environment { .. }))
            ),
            "{refused}"
        );
    }

    #[test]
    fn a_queued_pin_fails_after_a_worker_timeout_or_at_once_on_retirement() {
        for retired in [false, true] {
            let catalog = two_fleet_catalog();
            let mut policy = default_policy();
            policy.worker_timeout = Duration::from_secs(10);
            let mut scheduler = make_scheduler(&catalog, policy);
            let mut effects = Effects::new();
            let mut busy = worker_on_rootfs("small", "old", 1, "host:old");
            busy.max_inflight = Some(NonZeroU32::MIN);
            let old = scheduler.register(now(0), busy, &mut effects).expect("old");
            scheduler
                .execute(
                    now(1),
                    pinned_req("operations/running", "host:old"),
                    &mut effects,
                )
                .expect("running");
            let queued = scheduler
                .execute(
                    now(2),
                    pinned_req("operations/queued", "host:old"),
                    &mut effects,
                )
                .expect("queued behind the busy worker");
            if retired {
                scheduler
                    .set_draining(
                        now(3),
                        &FleetName::try_new("small").expect("fleet"),
                        &InstanceId::try_new("old").expect("instance"),
                        true,
                        &mut effects,
                    )
                    .expect("drain");
            }
            let mut effects = Effects::new();
            scheduler.on_worker_lost(now(3), old, &mut effects);
            let failed = |effects: &Effects| {
                effects.iter().any(|effect| {
                    matches!(
                        effect,
                        Effect::NotifyWatchers {
                            operation,
                            event: OperationUpdate::Failed(TerminalFailure::RootfsRetired { .. }),
                        } if *operation == queued
                    )
                })
            };
            assert_eq!(
                failed(&effects),
                retired,
                "retired {retired}: a blip must not fail it, retirement must: {effects:?}"
            );
            assert_eq!(
                queue_waits(&effects)
                    .iter()
                    .any(|&(operation, _, end)| operation == queued
                        && end == gang_spi::QueueEnd::Failed),
                retired,
                "a pinned action that fails while queued ends its wait as failed: {effects:?}"
            );
            if !retired {
                let mut later = Effects::new();
                scheduler.on_timer(now(3 + 10), &mut later);
                assert!(
                    failed(&later),
                    "a worker timeout without a reconnect fails it"
                );
            }
        }
    }

    /// Prunes the cordons `census` no longer lists, `grace_secs` after they were last seen.
    fn retain(scheduler: &mut Scheduler, at: u64, grace_secs: u64, census: &Census) {
        scheduler.retain_drains(
            now(at),
            now(at).tick,
            Duration::from_secs(grace_secs),
            census,
            &mut Effects::new(),
        );
    }

    /// The identities a failed pinned action was told are served, if `operation` failed that way.
    fn rootfs_failure(effects: &Effects, operation: OperationKey) -> Option<Vec<String>> {
        effects.iter().find_map(|effect| match effect {
            Effect::NotifyWatchers {
                operation: failed,
                event: OperationUpdate::Failed(TerminalFailure::RootfsRetired { offered, .. }),
            } if *failed == operation => Some(offered.clone()),
            _ => None,
        })
    }

    /// A worker on rootfs `host:x` with `mem_gib` of memory; an unavailable one takes no work.
    fn x_worker(
        fleet: &str,
        instance: &str,
        seed: u8,
        mem_gib: u64,
        available: bool,
    ) -> WorkerRegistration {
        let mut registration = worker_on_rootfs(fleet, instance, seed, "host:x");
        registration.capacity.memory = Bytes::gib(mem_gib);
        registration.ceilings.memory = Bytes::gib(mem_gib);
        if !available {
            registration.max_inflight = Some(NonZeroU32::MIN);
            registration.effective_max_inflight = Some(0);
        }
        registration
    }

    /// An action pinned to `host:x` whose 20 GiB history the 8 GiB small fleet cannot hold.
    fn pinned_20_gib(scheduler: &mut Scheduler, second: u64) -> OperationKey {
        let mut request = pinned_req("operations/pinned", "host:x");
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        scheduler
            .execute(now(second), request, &mut Effects::new())
            .expect("admitted")
    }

    /// Retires the large fleet's `host:x` worker for good.
    fn retire(scheduler: &mut Scheduler, worker: WorkerKey, at: u64, out: &mut Effects) {
        scheduler
            .set_draining(
                now(at),
                &FleetName::try_new("large").expect("fleet"),
                &InstanceId::try_new("i-large-x").expect("instance"),
                true,
                out,
            )
            .expect("drain");
        scheduler.on_worker_lost(now(at), worker, out);
    }

    #[test]
    fn a_narrowed_pinned_action_moves_to_a_fleet_still_serving_its_rootfs() {
        let mut scheduler = make_scheduler(&two_fleet_catalog(), default_policy());
        let mut out = Effects::new();
        let small = scheduler
            .register(now(1), x_worker("small", "i-small-x", 1, 8, true), &mut out)
            .expect("small");
        let large = scheduler
            .register(
                now(1),
                x_worker("large", "i-large-x", 2, 32, false),
                &mut out,
            )
            .expect("large");
        let (_, second) = seed_memory_history(&mut scheduler, 20);
        let operation = pinned_20_gib(&mut scheduler, second);
        assert_eq!(
            scheduler
                .operations()
                .get(operation)
                .expect("op")
                .candidates
                .iter()
                .collect::<Vec<_>>(),
            [1],
            "narrowed by history to the large fleet"
        );
        let mut out = Effects::new();
        retire(&mut scheduler, large, second, &mut out);
        assert!(
            rootfs_failure(&out, operation).is_none(),
            "the small fleet still serves host:x: {out:?}"
        );
        let op = scheduler.operations().get(operation).expect("op");
        assert_eq!(
            op.stage,
            OperationStage::Running,
            "placed, not waiting forever"
        );
        assert_eq!(
            op.reservation.memory,
            Bytes::gib(8),
            "clamped to the small fleet"
        );
        assert_eq!(extract_assign(&out).map(|(worker, ..)| worker), Some(small));
    }

    #[test]
    fn a_pinned_action_is_not_failed_while_an_admitted_fleet_serves_its_rootfs() {
        let mut policy = default_policy();
        policy.worker_timeout = Duration::from_secs(10);
        let mut scheduler = make_scheduler(&two_fleet_catalog(), policy);
        let (_, second) = seed_memory_history(&mut scheduler, 20);
        let mut out = Effects::new();
        scheduler
            .register(
                now(second),
                x_worker("small", "i-small-x", 1, 8, false),
                &mut out,
            )
            .expect("small");
        let large = scheduler
            .register(
                now(second),
                x_worker("large", "i-large-x", 2, 32, false),
                &mut out,
            )
            .expect("large");
        let operation = pinned_20_gib(&mut scheduler, second);
        let mut out = Effects::new();
        retire(&mut scheduler, large, second, &mut out);
        // Within the small worker's keepalive timeout, so it still serves host:x.
        scheduler.on_timer(now(second + 9), &mut out);
        assert!(
            rootfs_failure(&out, operation).is_none(),
            "the small fleet still serves host:x: {out:?}"
        );
        let op = scheduler.operations().get(operation).expect("op");
        assert_eq!(op.stage, OperationStage::Queued);
        assert_eq!(op.candidates.iter().collect::<Vec<_>>(), [0]);
    }

    #[test]
    fn a_fleet_that_starts_serving_a_rootfs_becomes_a_candidate() {
        let mut scheduler = make_scheduler(&two_fleet_catalog(), default_policy());
        let mut out = Effects::new();
        scheduler
            .register(
                now(1),
                x_worker("small", "i-small-x", 1, 8, false),
                &mut out,
            )
            .expect("small");
        let (_, second) = seed_memory_history(&mut scheduler, 20);
        let operation = pinned_20_gib(&mut scheduler, second);
        assert_eq!(
            scheduler
                .operations()
                .get(operation)
                .expect("op")
                .candidates
                .iter()
                .collect::<Vec<_>>(),
            [0],
            "only the small fleet serves host:x"
        );
        let mut out = Effects::new();
        let large = scheduler
            .register(
                now(second),
                x_worker("large", "i-large-x", 2, 32, true),
                &mut out,
            )
            .expect("large");
        let op = scheduler.operations().get(operation).expect("op");
        assert!(op.candidates.contains(1), "{:?}", op.candidates);
        assert_eq!(op.stage, OperationStage::Running);
        assert_eq!(extract_assign(&out).map(|(worker, ..)| worker), Some(large));
    }

    #[test]
    fn a_pinned_action_waiting_for_its_rootfs_is_refitted_to_a_shrinking_fleet() {
        // The small fleet's only host:x worker drops (a blip, not a retirement), so no fleet
        // serves the action's rootfs while it waits out the grace. A smaller host:test worker
        // then shrinks the small fleet: the waiting action's plan must follow that capacity.
        let mut policy = default_policy();
        policy.worker_timeout = Duration::from_secs(10);
        let mut scheduler = make_scheduler(&two_fleet_catalog(), policy);
        let mut out = Effects::new();
        let x_worker = scheduler
            .register(
                now(1),
                x_worker("small", "i-small-x", 1, 8, false),
                &mut out,
            )
            .expect("small");
        let (_, second) = seed_memory_history(&mut scheduler, 20);
        let operation = pinned_20_gib(&mut scheduler, second);
        scheduler.on_worker_lost(now(second), x_worker, &mut out);
        let mut smaller = worker_reg("small", "i-small-test", 2, 8_000, 6, 20);
        smaller.environment = Some("host:test".parse().expect("identity"));
        let mut out = Effects::new();
        scheduler
            .register(now(second + 1), smaller, &mut out)
            .expect("smaller");
        assert!(
            rootfs_failure(&out, operation).is_none(),
            "still within the grace"
        );
        let op = scheduler.operations().get(operation).expect("op");
        let catalog = scheduler.capacity().current();
        let largest_kb = op
            .candidates
            .iter()
            .filter_map(|fleet| catalog.fleets()[fleet].limit(property::MEMORY_KB))
            .max()
            .unwrap_or(0);
        assert!(
            op.reservation.memory.get() / 1024 <= largest_kb,
            "a queued action reserves {:?}, above every candidate's {largest_kb} KiB",
            op.reservation.memory
        );
    }

    #[test]
    fn an_inflight_update_that_raises_nothing_refits_nothing() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&catalog, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-live", 1, 8_000, 16, 100);
        reg.max_inflight = NonZeroU32::new(1);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        sched
            .execute(
                now(2),
                exec_req("operations/first", b"first", 100),
                &mut out,
            )
            .expect("first");
        let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        let sibling = sched
            .execute(
                now(3),
                exec_req("operations/sibling", b"sibling", 100),
                &mut out,
            )
            .expect("sibling");
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            &mut out,
        );
        let keepalive = |memory| WorkerEvent::KeepAlive {
            cache: None,
            memory_capacity: None,
            load: None,
            inflight: vec![crate::attempts::AttemptUsageUpdate {
                attempt_id: attempt_id.clone(),
                cpu_millicores: 0,
                memory,
            }],
            attempt_cpu: None,
        };
        sched.on_worker(now(4), worker, keepalive(Bytes::gib(6)), &mut out);
        let marker = ActionResources::default();
        sched.profiles.get_mut(&sibling).expect("profile").requested = marker;
        sched.on_worker(now(5), worker, keepalive(Bytes::gib(5)), &mut out);
        assert_eq!(
            sched.profile(sibling).expect("profile").requested,
            marker,
            "a peak below the live one leaves the shape, so no sibling is refitted"
        );
        sched.on_worker(now(6), worker, keepalive(Bytes::gib(7)), &mut out);
        assert_ne!(
            sched.profile(sibling).expect("profile").requested,
            marker,
            "a higher peak refits the siblings"
        );
    }

    #[test]
    fn a_requeued_pinned_action_still_fails_once_nothing_serves_its_rootfs() {
        let catalog = two_fleet_catalog();
        let mut policy = default_policy();
        policy.worker_timeout = Duration::from_secs(10);
        let mut scheduler = make_scheduler(&catalog, policy);
        let mut effects = Effects::new();
        let old = scheduler
            .register(
                now(0),
                worker_on_rootfs("small", "old", 1, "host:old"),
                &mut effects,
            )
            .expect("old");
        let running = scheduler
            .execute(
                now(1),
                pinned_req("operations/running", "host:old"),
                &mut effects,
            )
            .expect("dispatched");
        assert!(
            extract_assign(&effects).is_some(),
            "dispatched to the old worker"
        );
        let mut lost = Effects::new();
        scheduler.on_worker_lost(now(2), old, &mut lost);
        assert!(
            rootfs_failure(&lost, running).is_none(),
            "a lost worker is a blip, not a retirement"
        );
        let mut early = Effects::new();
        scheduler.on_timer(now(2 + 9), &mut early);
        assert!(
            rootfs_failure(&early, running).is_none(),
            "within the grace"
        );
        let mut late = Effects::new();
        scheduler.on_timer(now(2 + 10), &mut late);
        assert!(
            rootfs_failure(&late, running).is_some(),
            "the requeued action must not wait forever: {late:?}"
        );
    }

    #[test]
    fn a_regained_rootfs_restarts_the_grace_from_the_next_loss() {
        let catalog = two_fleet_catalog();
        let mut policy = default_policy();
        policy.worker_timeout = Duration::from_secs(10);
        let mut scheduler = make_scheduler(&catalog, policy);
        let mut effects = Effects::new();
        let single = |instance: &str, seed| {
            let mut registration = worker_on_rootfs("small", instance, seed, "host:old");
            registration.max_inflight = Some(NonZeroU32::MIN);
            registration
        };
        let first = scheduler
            .register(now(0), single("old", 1), &mut effects)
            .expect("old");
        let keys: Vec<OperationKey> = ["operations/a", "operations/b"]
            .into_iter()
            .map(|name| {
                scheduler
                    .execute(now(1), pinned_req(name, "host:old"), &mut effects)
                    .expect("admitted")
            })
            .collect();
        scheduler.on_worker_lost(now(2), first, &mut Effects::new());
        // The reconnecting worker takes one action, so the other stays queued while it serves. No
        // timer fires between the regain (t=5) and the second loss (t=8), so only the scan on
        // the regain can have cleared the first loss's grace.
        let second = scheduler
            .register(now(5), single("old", 2), &mut Effects::new())
            .expect("reconnected");
        let failed_by = |scheduler: &mut Scheduler, at| {
            let mut out = Effects::new();
            scheduler.on_timer(now(at), &mut out);
            keys.iter()
                .filter(|key| rootfs_failure(&out, **key).is_some())
                .count()
        };
        let mut lost = Effects::new();
        scheduler.on_worker_lost(now(8), second, &mut lost);
        assert!(
            keys.iter().all(|key| rootfs_failure(&lost, *key).is_none()),
            "a stale unserved_since would fail the queued action at once: {lost:?}"
        );
        assert_eq!(
            failed_by(&mut scheduler, 17),
            0,
            "the grace restarts at the second loss (t=8), not at the first (t=2) or the regain"
        );
        assert!(
            failed_by(&mut scheduler, 18) > 0,
            "and ends one worker_timeout after the second loss"
        );
    }

    #[test]
    fn holds_do_not_fail_queued_pins_of_the_old_rootfs() {
        for hold in ["handoff", "standby", "paused"] {
            let catalog = two_fleet_catalog();
            let mut policy = default_policy();
            policy.worker_timeout = Duration::from_secs(10);
            let mut scheduler = make_scheduler(&catalog, policy);
            let mut effects = Effects::new();
            let mut busy = worker_on_rootfs("small", "old", 1, "host:old");
            busy.max_inflight = Some(NonZeroU32::MIN);
            let worker = scheduler.register(now(0), busy, &mut effects).expect("old");
            let keys: Vec<OperationKey> = ["operations/a", "operations/b"]
                .into_iter()
                .map(|name| {
                    scheduler
                        .execute(now(1), pinned_req(name, "host:old"), &mut effects)
                        .expect("admitted")
                })
                .collect();
            let mut held = Effects::new();
            match hold {
                "handoff" => scheduler
                    .hand_off(now(2), false, &mut ControllerDrain::default(), &mut held)
                    .expect("handoff"),
                "standby" => {
                    scheduler.workers.change_drain(worker, |drain| {
                        drain.set(DrainSources::STANDBY, true);
                    });
                }
                _ => {
                    scheduler.workers.set_paused(worker, true);
                }
            }
            let mut early = Effects::new();
            scheduler.on_timer(now(3), &mut early);
            let mut late = Effects::new();
            scheduler.on_timer(now(2 + 60), &mut late);
            for key in &keys {
                for seen in [&held, &early, &late] {
                    assert!(
                        rootfs_failure(seen, *key).is_none(),
                        "{hold} holds the worker, it does not retire its rootfs: {seen:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_retiring_disconnect_fails_only_the_pins_of_that_workers_rootfs() {
        let catalog = two_fleet_catalog();
        let mut policy = default_policy();
        policy.worker_timeout = Duration::from_secs(10);
        let mut scheduler = make_scheduler(&catalog, policy);
        let mut effects = Effects::new();
        let mut workers = Vec::new();
        for (seed, instance, rootfs) in [(1, "old", "host:old"), (2, "mid", "host:mid")] {
            let mut registration = worker_on_rootfs("small", instance, seed, rootfs);
            registration.max_inflight = Some(NonZeroU32::MIN);
            workers.push(
                scheduler
                    .register(now(0), registration, &mut effects)
                    .expect("worker"),
            );
        }
        let mut queued = Vec::new();
        for (name, rootfs) in [
            ("operations/old-running", "host:old"),
            ("operations/mid-running", "host:mid"),
            ("operations/old-queued", "host:old"),
            ("operations/mid-queued", "host:mid"),
        ] {
            queued.push(
                scheduler
                    .execute(now(1), pinned_req(name, rootfs), &mut effects)
                    .expect("admitted"),
            );
        }
        let (old_queued, mid_queued) = (queued[2], queued[3]);
        scheduler.on_worker_lost(now(2), workers[1], &mut Effects::new());
        scheduler
            .set_draining(
                now(3),
                &FleetName::try_new("small").expect("fleet"),
                &InstanceId::try_new("old").expect("instance"),
                true,
                &mut Effects::new(),
            )
            .expect("drain");
        let mut retired = Effects::new();
        scheduler.on_worker_lost(now(3), workers[0], &mut retired);
        assert!(
            rootfs_failure(&retired, old_queued).is_some(),
            "the retired rootfs fails at once: {retired:?}"
        );
        assert!(
            rootfs_failure(&retired, mid_queued).is_none(),
            "another rootfs only had a blip and keeps its grace: {retired:?}"
        );
    }

    #[test]
    fn a_queued_pin_fails_when_only_another_fleet_outside_its_candidates_serves_it() {
        let catalog = two_fleet_catalog();
        let mut policy = default_policy();
        policy.worker_timeout = Duration::from_secs(10);
        let mut scheduler = make_scheduler(&catalog, policy);
        let mut effects = Effects::new();
        let small = scheduler
            .register(
                now(0),
                worker_on_rootfs("small", "old-small", 1, "host:old"),
                &mut effects,
            )
            .expect("small");
        scheduler
            .register(
                now(0),
                worker_on_rootfs("large", "old-large", 2, "host:old"),
                &mut effects,
            )
            .expect("large keeps serving host:old");
        let mut request = pinned_req("operations/small-only", "host:old");
        request
            .platform_properties
            .insert(property::FLEET.to_owned(), "small".to_owned());
        let running = scheduler
            .execute(now(1), request, &mut effects)
            .expect("the small fleet serves host:old");
        scheduler.on_worker_lost(now(2), small, &mut Effects::new());
        let mut late = Effects::new();
        scheduler.on_timer(now(2 + 10), &mut late);
        let offered = rootfs_failure(&late, running)
            .expect("the large fleet is not a candidate, so nothing serves the pin");
        assert!(
            !offered.iter().any(|identity| identity == "host:old"),
            "the refusal lists only what the action's fleets serve: {offered:?}"
        );
    }

    #[test]
    fn an_unpinned_request_and_the_retired_legacy_label_are_refused() {
        let (mut scheduler, _, _) = rollout_scheduler();
        let mut effects = Effects::new();
        let mut unpinned_req = exec_req("operations/unpinned", b"unpinned", 100);
        unpinned_req
            .platform_properties
            .remove(property::ACTION_ENVIRONMENT);
        let unpinned = scheduler
            .execute(now(1), unpinned_req, &mut effects)
            .expect_err("unpinned requests are refused");
        assert!(matches!(
            unpinned,
            ExecuteError::Admission(AdmissionError::Refused(Refusal::Unpinned))
        ));
        for malformed in ["identity-roots-v1", "nonsense"] {
            let refused = scheduler
                .execute(
                    now(2),
                    pinned_req(&format!("operations/{malformed}"), malformed),
                    &mut effects,
                )
                .expect_err("malformed");
            assert!(matches!(
                refused,
                ExecuteError::Admission(AdmissionError::Refused(
                    Refusal::InvalidEnvironment { .. }
                ))
            ));
        }
    }

    #[test]
    fn surge_connection_stays_out_of_dispatch_until_atomic_swap() {
        let catalog = two_fleet_catalog();
        let mut scheduler = make_scheduler(&catalog, default_policy());
        scheduler.set_dispatch_limits(&[1, 1]).expect("limits");
        let mut effects = Effects::new();
        let mut original = worker_reg("small", "old", 1, 8_000, 16, 20);
        original.max_inflight = Some(NonZeroU32::MIN);
        let fleet = original.fleet.clone();
        let instance = Arc::clone(&original.instance);
        let old = scheduler
            .register(now(0), original, &mut effects)
            .expect("old");
        scheduler
            .execute(
                now(1),
                exec_req("operations/running", b"running", 100),
                &mut effects,
            )
            .expect("running request");
        assert_eq!(extract_assign(&effects).expect("old assigned").0, old);
        let mut effects = Effects::new();
        scheduler
            .execute(
                now(2),
                exec_req("operations/queued", b"queued", 100),
                &mut effects,
            )
            .expect("queued request");
        let new = scheduler
            .register(
                now(3),
                worker_reg("small", "new", 2, 8_000, 16, 20),
                &mut effects,
            )
            .expect("surge");
        let standby = scheduler.workers().get(new).expect("surge").id.clone();
        assert!(extract_assign(&effects).is_none());
        assert!(
            !scheduler
                .workers()
                .get(old)
                .expect("old")
                .drain()
                .blocks_assignment()
        );
        assert!(
            scheduler
                .workers()
                .get(new)
                .expect("surge")
                .drain()
                .blocks_assignment()
        );
        scheduler
            .swap_instance(now(4), &fleet, &instance, &standby, &mut effects)
            .expect("swap");
        assert_eq!(extract_assign(&effects).expect("new assigned").0, new);
        assert!(
            scheduler
                .workers()
                .get(old)
                .expect("cordoned")
                .drain()
                .blocks_assignment()
        );
        assert!(
            !scheduler
                .workers()
                .get(new)
                .expect("active")
                .drain()
                .blocks_assignment()
        );
        let remaining = Census::new(vec![(
            fleet,
            Arc::clone(&scheduler.workers().get(new).expect("new").instance),
        )]);
        retain(&mut scheduler, 5, 1, &remaining);
        retain(&mut scheduler, 7, 1, &remaining);
        scheduler.on_worker_lost(now(8), new, &mut effects);
        let mut snapshot = SchedulerSnapshot::default();
        scheduler.snapshot(now(8), &mut snapshot);
        assert_eq!(snapshot.workers.len(), 1);
        assert!(snapshot.workers[0].draining);
        assert!(
            scheduler
                .workers()
                .get(old)
                .expect("detached stream")
                .drain()
                .blocks_assignment()
        );
    }

    fn register_at_limit() -> (Scheduler, Vec<WorkerKey>, Effects) {
        let catalog = two_fleet_catalog();
        register_twelve_plus_surge(make_scheduler(&catalog, default_policy()))
    }

    fn register_twelve_plus_surge(
        mut scheduler: Scheduler,
    ) -> (Scheduler, Vec<WorkerKey>, Effects) {
        scheduler.set_dispatch_limits(&[12, 12]).expect("limits");
        let mut effects = Effects::new();
        let workers = (0..13)
            .map(|index| {
                scheduler
                    .register(
                        now(0),
                        worker_reg("small", &format!("host-{index}"), index, 8_000, 16, 20),
                        &mut effects,
                    )
                    .expect("worker")
            })
            .collect();
        (scheduler, workers, effects)
    }

    fn dispatchable(scheduler: &Scheduler, workers: &[WorkerKey]) -> usize {
        workers
            .iter()
            .filter(|&&worker| {
                scheduler
                    .workers()
                    .get(worker)
                    .is_some_and(|worker| !worker.drain().blocks_assignment())
            })
            .count()
    }

    #[test]
    fn successor_promotes_only_twelve_of_thirteen_registrations() {
        let (mut old, _, mut effects) = register_at_limit();
        let mut drain = ControllerDrain::default();
        old.hand_off(now(1), true, &mut drain, &mut effects)
            .expect("handoff");
        assert!(drain.complete);
        let catalog = two_fleet_catalog();
        let successor =
            Scheduler::new(default_policy(), &catalog, old.into_learned()).expect("successor");
        let (scheduler, workers, _) = register_twelve_plus_surge(successor);
        assert_eq!(dispatchable(&scheduler, &workers), 12);
        assert_eq!(dispatchable(&scheduler, &workers[12..]), 0);
    }

    #[test]
    fn scale_in_drain_promotes_standby_at_twelve() {
        let (mut scheduler, workers, mut effects) = register_at_limit();
        let (fleet, instance) = (
            FleetName::try_new("small").expect("fleet"),
            InstanceId::try_new("host-0").expect("instance"),
        );
        scheduler
            .set_draining(now(1), &fleet, &instance, true, &mut effects)
            .expect("drain");
        assert_eq!(dispatchable(&scheduler, &workers), 12);
        assert_eq!(dispatchable(&scheduler, &workers[12..]), 1);
    }

    #[test]
    fn cancelled_drain_keeps_worker_on_standby_when_all_slots_are_taken() {
        let (mut scheduler, workers, mut effects) = register_at_limit();
        let (fleet, instance) = (
            FleetName::try_new("small").expect("fleet"),
            InstanceId::try_new("host-0").expect("instance"),
        );
        scheduler
            .set_draining(now(1), &fleet, &instance, true, &mut effects)
            .expect("drain");
        scheduler
            .set_draining(now(2), &fleet, &instance, false, &mut effects)
            .expect("cancel drain");
        assert_eq!(dispatchable(&scheduler, &workers), 12);
        assert_eq!(dispatchable(&scheduler, &workers[..1]), 0);
    }

    #[test]
    fn reconnect_on_an_active_instance_does_not_consume_another_host_slot() {
        let (mut scheduler, mut workers, mut effects) = register_at_limit();
        let reconnected = scheduler
            .register(
                now(1),
                worker_reg("small", "host-0", 42, 8_000, 16, 20),
                &mut effects,
            )
            .expect("reconnect");
        workers[0] = reconnected;
        assert_eq!(dispatchable(&scheduler, &workers), 12);
        assert_eq!(dispatchable(&scheduler, &workers[..1]), 1);
        assert_eq!(dispatchable(&scheduler, &workers[12..]), 0);
    }

    /// The build every [`exec_req`] request belongs to.
    fn build() -> BuildId {
        "12rsfjsg79g6h7f3".parse::<BuildId>().expect("build")
    }

    fn exec_req(name: &str, digest_seed: &[u8], priority: i32) -> AdmissionRequest {
        AdmissionRequest {
            name: OperationName::try_new(name).expect("op"),
            action_digest: Digest::from_bytes(digest_seed),
            command_digest: format!("cmd-{name}"),
            platform_properties: [
                (property::ISA.to_owned(), "x86-64".to_owned()),
                (
                    property::ACTION_ENVIRONMENT.to_owned(),
                    "host:test".to_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            skip_cache_lookup: false,
            do_not_cache: false,
            source: SourceId::from_identity_str("local:alice"),
            build: Some(build()),
            target: Some(TargetLabel::try_new("//app:bin").expect("target")),
            mnemonic: Some(Mnemonic::try_new("Rustc").expect("mnemonic")),
            priority,
            initial_watchers: 1,
        }
    }

    fn extract_assign(effects: &Effects) -> Option<(WorkerKey, AttemptKey, AttemptId, CpuWeight)> {
        effects.iter().find_map(|e| match e {
            Effect::AssignWorker {
                worker,
                attempt,
                attempt_id,
                cpu_weight,
                ..
            } => Some((*worker, *attempt, attempt_id.clone(), *cpu_weight)),
            _ => None,
        })
    }

    fn finish_attempt_ok(
        sched: &mut Scheduler,
        worker: WorkerKey,
        attempt_id: AttemptId,
        t_start: u64,
        t_end: u64,
    ) -> Effects {
        let mut out = Effects::new();
        sched.on_worker(
            now(t_start),
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            &mut out,
        );
        sched.on_worker(
            now(t_end),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt_id.clone(),
                usage: AttemptUsage::default(),
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        sched.on_worker(
            now(t_end + 1),
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: Some((now(t_start).wall, now(t_end).wall)),
            }),
            &mut out,
        );
        out
    }

    fn ok_usage() -> AttemptUsage {
        AttemptUsage {
            cpu_pressure: None,
            io_pressure: None,
            cpu_starved: false,
            peak_memory: Some(Bytes::gib(1)),
            peak_disk: Some(Bytes::gib(1)),
            cpu_time: Some(Duration::from_secs(2)),
            wall_time: Duration::from_secs(2),
            oom_kills: 0,
        }
    }

    #[test]
    fn inflight_cpu_spike_learns_measured_memory_not_reservation() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&catalog, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-live", 1, 8_000, 16, 100);
        reg.ceilings.cpu_millicores = 8_000;
        reg.max_inflight = NonZeroU32::new(1);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        let operation = sched
            .execute(
                now(2),
                exec_req("operations/first", b"first", 100),
                &mut out,
            )
            .expect("first");
        let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        let sibling = sched
            .execute(
                now(3),
                exec_req("operations/sibling", b"sibling", 100),
                &mut out,
            )
            .expect("sibling");
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            &mut out,
        );
        let key = sched
            .profiles
            .get(&operation)
            .and_then(|profile| profile.history.key().cloned())
            .expect("history key");
        for time in [4, 5] {
            sched.on_worker(
                now(time),
                worker,
                WorkerEvent::KeepAlive {
                    cache: None,
                    memory_capacity: None,
                    load: None,
                    inflight: vec![crate::attempts::AttemptUsageUpdate {
                        attempt_id: attempt_id.clone(),
                        cpu_millicores: 6_000,
                        memory: Bytes::new(512 * 1024 * 1024),
                    }],
                    attempt_cpu: None,
                },
                &mut out,
            );
        }
        assert_eq!(sched.live_usage(&key).memory_kb, 512 * 1024);
        let fresh = fresh_reservation(&mut sched, 5, "operations/fresh");
        assert_eq!(
            sched
                .operations()
                .get(sibling)
                .expect("sibling")
                .reservation,
            fresh,
            "a queued sibling follows the live history exactly as a fresh admission would"
        );
    }

    #[test]
    fn a_cold_keys_cpu_estimate_follows_the_latest_inflight_report() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&catalog, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-live", 1, 8_000, 16, 100);
        reg.ceilings.cpu_millicores = 8_000;
        reg.max_inflight = NonZeroU32::new(1);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        let operation = sched
            .execute(
                now(2),
                exec_req("operations/first", b"first", 100),
                &mut out,
            )
            .expect("first");
        let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        let sibling = sched
            .execute(
                now(3),
                exec_req("operations/sibling", b"sibling", 100),
                &mut out,
            )
            .expect("sibling");
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            &mut out,
        );
        let key = sched
            .profiles
            .get(&operation)
            .and_then(|profile| profile.history.key().cloned())
            .expect("history key");
        let mut queued_cpu = Vec::new();
        for (time, cpu_millicores) in [(4, 6_000), (5, 2_000), (6, 0)] {
            sched.on_worker(
                now(time),
                worker,
                WorkerEvent::KeepAlive {
                    cache: None,
                    memory_capacity: None,
                    load: None,
                    inflight: vec![crate::attempts::AttemptUsageUpdate {
                        attempt_id: attempt_id.clone(),
                        cpu_millicores,
                        memory: Bytes::new(512 * 1024 * 1024),
                    }],
                    attempt_cpu: None,
                },
                &mut out,
            );
            let fresh = fresh_reservation(&mut sched, time, &format!("operations/fresh-{time}"));
            let queued = sched
                .operations()
                .get(sibling)
                .expect("sibling")
                .reservation;
            assert_eq!(
                queued, fresh,
                "the queued sibling follows the estimate as a fresh admission would at {time}"
            );
            queued_cpu.push(queued.cpu_millicores);
        }
        assert!(
            queued_cpu[0] > queued_cpu[1] && queued_cpu[1] == queued_cpu[2],
            "the queued sibling's CPU follows a lowered estimate down and keeps it when a report \
             carries none: {queued_cpu:?}"
        );
        assert_eq!(
            sched.live_usage(&key).cpu_millicores,
            2_000,
            "a lower estimate replaces a higher one, and a report without one keeps it"
        );
    }

    /// A scheduler with one single-slot worker running `operations/first` and its sibling
    /// `operations/sibling` queued behind it, both of `//app:bin` on `Rustc`.
    fn running_with_queued_sibling(
        sched: &mut Scheduler,
    ) -> (WorkerKey, AttemptId, OperationKey, OperationKey) {
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-live", 1, 8_000, 16, 100);
        reg.ceilings.cpu_millicores = 8_000;
        reg.max_inflight = NonZeroU32::new(1);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        let operation = sched
            .execute(
                now(2),
                exec_req("operations/first", b"first", 100),
                &mut out,
            )
            .expect("first");
        let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        let sibling = sched
            .execute(
                now(3),
                exec_req("operations/sibling", b"sibling", 100),
                &mut out,
            )
            .expect("sibling");
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            &mut out,
        );
        (worker, attempt_id, operation, sibling)
    }

    fn report_inflight(
        sched: &mut Scheduler,
        (second, worker): (u64, WorkerKey),
        attempt_id: &AttemptId,
        cpu_millicores: u64,
        memory: Bytes,
    ) {
        sched.on_worker(
            now(second),
            worker,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                load: None,
                inflight: vec![crate::attempts::AttemptUsageUpdate {
                    attempt_id: attempt_id.clone(),
                    cpu_millicores,
                    memory,
                }],
                attempt_cpu: None,
            },
            &mut Effects::new(),
        );
    }

    fn report_pressure_kill(
        sched: &mut Scheduler,
        (second, worker): (u64, WorkerKey),
        attempt_id: AttemptId,
        peak_memory: Bytes,
    ) {
        sched.on_worker(
            now(second),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id,
                usage: AttemptUsage {
                    peak_memory: Some(peak_memory),
                    ..ok_usage()
                },
                termination: Termination::Killed(KillCause::MemoryPressure),
                side_channel_memory_failure: false,
            }),
            &mut Effects::new(),
        );
    }

    #[test]
    fn an_ended_attempt_leaves_its_cold_key_to_the_sibling_cpu_estimate() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&catalog, default_policy());
        for index in 0..5 {
            assert!(sched.learned.histories_mut().resource_mut().observe(
                crate::sketch::SketchKey::for_attempt(
                    Some(&format!("//app:sibling_{index}")),
                    Some("Rustc"),
                    "",
                ),
                &crate::sketch::Observation {
                    cpu_millicores: Some(3_000),
                    now_s: 1,
                    ..crate::sketch::Observation::default()
                },
                &mut crate::sketch::OperationPeaks::default(),
            ));
        }
        let estimate = sched
            .learned
            .histories_mut()
            .resource_mut()
            .sibling_cpu("//app:bin", "Rustc", 2)
            .expect("sibling estimate");
        let (worker, attempt_id, _, _) = running_with_queued_sibling(&mut sched);
        report_inflight(
            &mut sched,
            (4, worker),
            &attempt_id,
            6_000,
            Bytes::new(512 * 1024 * 1024),
        );
        let running = fresh_reservation(&mut sched, 4, "operations/running");
        assert!(
            running.cpu_millicores > estimate,
            "the running attempt's estimate bounds its cold key: {running:?}"
        );
        report_pressure_kill(
            &mut sched,
            (5, worker),
            attempt_id,
            Bytes::new(512 * 1024 * 1024),
        );
        let after = fresh_reservation(&mut sched, 6, "operations/after");
        assert_eq!(
            after.cpu_millicores, estimate,
            "the killed attempt's CPU is neither learned nor live: its siblings' estimate applies"
        );
    }

    #[test]
    fn a_runaway_attempt_stops_bounding_its_history_when_it_ends() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&catalog, default_policy());
        let key = crate::sketch::SketchKey::for_attempt(Some("//app:bin"), Some("Rustc"), "");
        for _ in 0..40 {
            assert!(sched.learned.histories_mut().resource_mut().observe(
                key.clone(),
                &crate::sketch::Observation {
                    peak_memory_kb: 1024 * 1024,
                    cpu_millicores: Some(1_000),
                    now_s: 1,
                    ..crate::sketch::Observation::default()
                },
                &mut crate::sketch::OperationPeaks::default(),
            ));
        }
        let (worker, attempt_id, _, sibling) = running_with_queued_sibling(&mut sched);
        let reservation = |sched: &Scheduler| {
            sched
                .operations()
                .get(sibling)
                .expect("sibling")
                .reservation
        };
        let settled = reservation(&sched);
        report_inflight(&mut sched, (4, worker), &attempt_id, 1_000, Bytes::gib(12));
        assert!(
            reservation(&sched).memory >= Bytes::gib(12),
            "a running attempt's working set bounds its siblings"
        );
        report_pressure_kill(&mut sched, (5, worker), attempt_id, Bytes::gib(12));
        let after = fresh_reservation(&mut sched, 6, "operations/after");
        assert!(
            after.memory < Bytes::gib(12),
            "one kill among 41 samples does not move the p95 bucket, and the ended attempt bounds \
             nothing: {after:?}, settled at {settled:?}"
        );
        assert_eq!(
            reservation(&sched).memory,
            after.memory,
            "the queued sibling refits down with it"
        );
    }

    #[test]
    fn sibling_refit_keeps_a_jointly_placeable_reservation() {
        let fleet = |name: &str, vcpus, memory| {
            FleetProperties::new(
                &FleetName::try_new(name).expect("fleet"),
                Isa::X86_64,
                &"bwrap",
                &"host:test".parse().expect("env"),
                Resources {
                    vcpus,
                    memory: Bytes::gib(memory),
                    disk: Bytes::gib(100),
                },
                &FleetActionPolicy::default(),
                std::iter::empty(),
            )
        };
        let catalog = FleetCatalog::try_new(vec![fleet("memory", 4, 16), fleet("cpu", 16, 8)])
            .expect("catalog");
        let mut policy = default_policy();
        policy.actions.cold_start.memory = gang_config::WholeKib::from_units(16 * 1024 * 1024);
        let mut sched = make_scheduler(&catalog, policy);
        let mut out = Effects::new();
        let mut reg = worker_reg("memory", "i-memory", 1, 4_000, 16, 100);
        reg.ceilings.cpu_millicores = 4_000;
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        let mut reg = worker_reg("cpu", "i-cpu", 2, 16_000, 8, 100);
        reg.ceilings.cpu_millicores = 16_000;
        sched.register(now(1), reg, &mut out).expect("cpu worker");
        sched
            .execute(
                now(2),
                exec_req("operations/first", b"first", 100),
                &mut out,
            )
            .expect("first");
        let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        let sibling = sched
            .execute(
                now(3),
                exec_req("operations/sibling", b"sibling", 100),
                &mut out,
            )
            .expect("sibling");
        assert_eq!(
            sched.operations().get(sibling).expect("sibling").stage,
            OperationStage::Queued
        );
        sched.workers.set_going_away(worker);
        sched.on_worker(
            now(4),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id,
                // A measured memory peak: memory no natural exit measured takes its cold default.
                usage: AttemptUsage {
                    cpu_time: Some(Duration::from_secs(40)),
                    peak_memory: Some(Bytes::gib(1)),
                    wall_time: Duration::from_secs(3),
                    ..AttemptUsage::default()
                },
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        // 40 s of CPU over 3 s is a 13333m average; its bucket midpoint with 20% headroom is
        // 14805m, far above the 4000m memory fleet. The refit fits it to one fleet, as a fresh
        // admission would, so it is placeable there at once.
        let op = sched.operations().get(sibling).expect("sibling");
        assert_eq!(op.reservation.cpu_millicores, 14_805);
        assert_eq!(op.stage, OperationStage::Running, "placed on the CPU fleet");
        let sibling = op.reservation;
        assert_eq!(
            sibling,
            fresh_reservation(&mut sched, 4, "operations/fresh")
        );
    }

    #[test]
    fn new_memory_history_narrows_a_queued_sibling_and_never_fails_it() {
        for fleets in [
            vec![fleet_props("small", 64, None)],
            vec![
                fleet_props("small", 64, None),
                fleet_props("large", 128, None),
            ],
        ] {
            let single = fleets.len() == 1;
            let cat = FleetCatalog::try_new(fleets).expect("catalog");
            let mut sched = make_scheduler(&cat, default_policy());
            let mut out = Effects::new();
            let mut reg = worker_reg("small", "i-small", 1, 16_000, 64, 100);
            reg.max_inflight = NonZeroU32::new(1);
            let worker = sched.register(now(1), reg, &mut out).expect("worker");
            sched
                .execute(
                    now(2),
                    exec_req("operations/first", b"first", 100),
                    &mut out,
                )
                .expect("first");
            let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
            let sibling = sched
                .execute(
                    now(3),
                    exec_req("operations/sibling", b"sibling", 100),
                    &mut out,
                )
                .expect("sibling");
            out.clear();
            sched.on_worker(
                now(4),
                worker,
                WorkerEvent::Executed(WorkerExecuted {
                    attempt_id,
                    usage: AttemptUsage {
                        peak_memory: Some(Bytes::gib(100)),
                        wall_time: Duration::from_secs(10),
                        ..AttemptUsage::default()
                    },
                    termination: Termination::Exited,
                    side_channel_memory_failure: false,
                }),
                &mut out,
            );
            let op = sched.operations().get(sibling).expect("sibling");
            if single {
                assert!(
                    !op.stage.is_terminal(),
                    "learned demand never fails an operation"
                );
                assert_eq!(op.candidates.iter().collect::<Vec<_>>(), [0]);
                assert_eq!(
                    op.reservation.memory,
                    Bytes::gib(64),
                    "clamped at the only fleet's usable ceiling"
                );
            } else {
                assert_eq!(op.stage, OperationStage::Queued);
                assert_eq!(op.candidates.iter().collect::<Vec<_>>(), [1]);
                assert_eq!(op.reservation.memory, Bytes::gib(120));
            }
        }
    }

    #[test]
    fn a_capacity_change_refits_queued_actions_and_places_them() {
        // After a restart the catalog starts from estimates: an action fitted to the 128 GiB
        // estimate is refit when a smaller worker registers, instead of waiting for no worker.
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let (_, second) = seed_memory_history(&mut sched, 100);
        let mut request = exec_req("operations/estimated", b"estimated", 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let operation = sched
            .execute(now(second), request, &mut Effects::new())
            .expect("admitted");
        let fitted = sched.operations().get(operation).expect("op").reservation;
        assert_eq!(fitted.memory, Bytes::gib(120), "fitted to the estimate");
        sched
            .register(
                now(second),
                worker_reg("small", "i-small", 1, 16_000, 64, 100),
                &mut Effects::new(),
            )
            .expect("smaller worker");
        let op = sched.operations().get(operation).expect("op");
        assert_eq!(
            op.reservation.memory,
            Bytes::gib(64),
            "refit at the observed ceiling"
        );
        assert_eq!(op.stage, OperationStage::Running, "and placed");
    }

    #[test]
    fn an_action_running_through_a_capacity_change_requeues_refit() {
        // Capacity shrinks while the action runs on a worker that then leaves: its requeue must
        // carry a reservation fitted to the capacity now observed, or no worker can place it.
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let first = sched
            .register(
                now(1),
                worker_reg("small", "i-first", 1, 16_000, 128, 100),
                &mut out,
            )
            .expect("first worker");
        let (_, second) = seed_memory_history(&mut sched, 100);
        let mut request = exec_req("operations/running", b"running", 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let operation = sched
            .execute(now(second), request, &mut out)
            .expect("admitted");
        let op = sched.operations().get(operation).expect("op");
        assert_eq!(
            op.stage,
            OperationStage::Running,
            "placed on the first worker"
        );
        assert_eq!(op.reservation.memory, Bytes::gib(120));
        sched
            .register(
                now(second),
                worker_reg("small", "i-smaller", 2, 16_000, 64, 100),
                &mut out,
            )
            .expect("smaller worker");
        sched.on_worker_lost(now(second), first, &mut out);
        let op = sched.operations().get(operation).expect("op");
        assert_eq!(
            op.reservation.memory,
            Bytes::gib(64),
            "requeued at the observed ceiling"
        );
        assert_eq!(
            op.stage,
            OperationStage::Running,
            "and placed on the smaller worker"
        );
    }

    #[test]
    fn a_refit_widens_back_to_a_fleet_an_earlier_refit_dropped() {
        // After a restart both fleets are estimated. Large registering at 120 GiB drops it for
        // the unobserved small fleet; small then registering at 62 GiB leaves no fleet that may
        // hold the 126 GiB demand, so every admitted fleet returns and large fits it at 120 GiB.
        let cat = FleetCatalog::try_new(vec![
            fleet_props("small", 64, None),
            fleet_props("large", 128, None),
        ])
        .expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let (_, second) = seed_memory_history(&mut sched, 126);
        let mut request = exec_req("operations/widened", b"widened", 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let operation = sched
            .execute(now(second), request, &mut Effects::new())
            .expect("admitted");
        let mut out = Effects::new();
        let large = sched
            .register(
                now(1),
                worker_reg("large", "i-large", 1, 16_000, 120, 100),
                &mut out,
            )
            .expect("large worker");
        let op = sched.operations().get(operation).expect("op");
        assert_eq!(op.candidates.iter().collect::<Vec<_>>(), [0]);
        assert_eq!(op.reservation.memory, Bytes::gib(64));
        out.clear();
        sched
            .register(
                now(1),
                worker_reg("small", "i-small", 2, 16_000, 62, 100),
                &mut out,
            )
            .expect("small worker");
        let op = sched.operations().get(operation).expect("op");
        assert!(
            op.candidates.contains(1),
            "large must return as a candidate: {:?}",
            op.candidates
        );
        assert_eq!(op.reservation.memory, Bytes::gib(120));
        assert_eq!(
            extract_assign(&out).map(|(worker, ..)| worker),
            Some(large),
            "the refit places it on the idle large worker without another event"
        );
    }

    #[test]
    fn a_reservation_clamped_to_an_estimate_rises_when_workers_advertise_more() {
        let mut sched = make_scheduler(&arm_catalog(63), default_policy());
        let (_, second) = seed_memory_history(&mut sched, 100);
        let mut request = exec_req("operations/rises", b"rises", 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let operation = sched
            .execute(now(second), request, &mut Effects::new())
            .expect("admitted");
        let fitted = sched.operations().get(operation).expect("op").reservation;
        assert_eq!(fitted.memory, Bytes::gib(63), "clamped to the estimate");
        sched
            .register(now(second), large_worker("i-large", 1), &mut Effects::new())
            .expect("large worker");
        let op = sched.operations().get(operation).expect("op");
        assert_eq!(
            op.reservation.memory,
            Bytes::gib(120),
            "refit from history, not from the clamped reservation"
        );
        assert_eq!(op.stage, OperationStage::Running);
    }

    /// Kills `worker`'s attempt `attempt_id` for memory with an optional measured `peak`.
    fn kill_for_memory(
        sched: &mut Scheduler,
        worker: WorkerKey,
        attempt_id: AttemptId,
        peak: Option<Bytes>,
        second: u64,
    ) {
        let mut out = Effects::new();
        sched.on_worker(
            now(second),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt_id.clone(),
                usage: AttemptUsage {
                    peak_memory: peak,
                    wall_time: Duration::from_secs(1),
                    ..AttemptUsage::default()
                },
                termination: Termination::Killed(KillCause::Oom),
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        sched.on_worker(
            now(second),
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            &mut out,
        );
    }

    /// Places a 64 GiB cold-start `//app:history` action on a 128 GiB worker and kills it there
    /// without a measured peak: escalation doubles it to 128 GiB, while its history's kill sample
    /// asks only 76.8 GiB. Returns the scheduler, the worker and the operation.
    fn escalated_to_128_gib() -> (Scheduler, WorkerKey, OperationKey) {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("catalog");
        let mut policy = default_policy();
        policy.actions.cold_start.memory = gang_config::WholeKib::from_units(64 * 1024 * 1024);
        let mut sched = make_scheduler(&cat, policy);
        let mut out = Effects::new();
        let worker = sched
            .register(
                now(1),
                worker_reg("small", "i-large", 1, 16_000, 128, 100),
                &mut out,
            )
            .expect("large worker");
        let mut request = exec_req("operations/escalated", b"escalated", 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let operation = sched.execute(now(2), request, &mut out).expect("admitted");
        let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        assert_eq!(
            sched
                .operations()
                .get(operation)
                .expect("op")
                .reservation
                .memory,
            Bytes::gib(64)
        );
        kill_for_memory(&mut sched, worker, attempt_id, None, 3);
        let op = sched.operations().get(operation).expect("op");
        assert_eq!(
            op.reservation.memory,
            Bytes::gib(128),
            "escalated to 128 GiB"
        );
        (sched, worker, operation)
    }

    #[test]
    fn an_escalation_survives_a_temporary_shrink() {
        let (mut sched, _, operation) = escalated_to_128_gib();
        let mut out = Effects::new();
        let small = sched
            .register(
                now(4),
                worker_reg("small", "i-small", 2, 16_000, 64, 100),
                &mut out,
            )
            .expect("small worker");
        let shrunk = sched.operations().get(operation).expect("op").reservation;
        assert_eq!(shrunk.memory, Bytes::gib(64), "bounded by the shrink");
        sched.on_worker_lost(now(5), small, &mut out);
        let restored = sched.operations().get(operation).expect("op").reservation;
        assert_eq!(
            restored.memory,
            Bytes::gib(128),
            "capacity recovered, so the escalation returns, not the 76.8 GiB its history asks"
        );
    }

    #[test]
    fn an_escalated_operation_keeps_its_step_through_a_sibling_refit() {
        let (mut sched, _, operation) = escalated_to_128_gib();
        let key = crate::sketch::SketchKey::for_attempt(Some("//app:history"), Some("Rustc"), "");
        assert!(sched.learned.histories_mut().resource_mut().observe(
            key.clone(),
            &crate::sketch::Observation {
                peak_memory_kb: 8 * 1024 * 1024,
                now_s: 4,
                ..crate::sketch::Observation::default()
            },
            &mut crate::sketch::OperationPeaks::default(),
        ));
        let _opened = sched.refit_siblings_of(&key, now(4), None);
        assert_eq!(
            sched
                .operations()
                .get(operation)
                .expect("op")
                .reservation
                .memory,
            Bytes::gib(128),
            "a refit from history keeps the operation's own escalation"
        );
    }

    #[test]
    fn refit_propagates_expected_cpu_only_change_and_voids_block() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let key = crate::sketch::SketchKey::for_attempt(Some("//app:cpu"), Some("Rustc"), "");
        // Seed high CPU history so expected_cpu starts high under an 8 core explicit floor
        // (Background tier stays elastic so expected_cpu drives placement).
        assert!(sched.learned.histories_mut().resource_mut().observe(
            key.clone(),
            &crate::sketch::Observation {
                cpu_millicores: Some(4_000),
                peak_memory_kb: 1024 * 1024,
                now_s: 1,
                ..crate::sketch::Observation::default()
            },
            &mut crate::sketch::OperationPeaks::default(),
        ));
        let mut request = exec_req("operations/cpu-refit", b"operations/cpu-refit", 10);
        request.target = Some(TargetLabel::try_new("//app:cpu").expect("target"));
        request.mnemonic = Some(Mnemonic::try_new("Rustc").expect("mnemonic"));
        request
            .platform_properties
            .insert(property::CPU_MILLICORES.to_owned(), "8000".to_owned());
        let op_key = sched
            .execute(now(1), request, &mut Effects::new())
            .expect("admitted");
        let before = sched.operations().get(op_key).expect("op");
        let entry = QueueKey::new(before.priority, before.seq, op_key);
        let res_before = before.reservation;
        let expected_before = before.expected_cpu_millicores;
        assert_eq!(res_before.cpu_millicores, 8_000);
        assert!(expected_before >= 4_000);

        // Give the op a pending block so we can verify void_block runs.
        sched.queue.record_block(
            &mut sched.operations,
            entry,
            None,
            crate::pending::Block::CpuSaturation,
            crate::pending::Coverage::All,
        );
        // Clear any prior unreasoned entries.
        let _ = sched.queue.take_unreasoned();

        // Replace history with lower CPU demand while keeping reservation held at the 8_000 floor.
        let sketch = sched.learned.histories_mut().resource_mut();
        sketch.clear();
        for second in 2..=6 {
            assert!(sketch.observe(
                key.clone(),
                &crate::sketch::Observation {
                    cpu_millicores: Some(1_000),
                    peak_memory_kb: 1024 * 1024,
                    now_s: second,
                    ..crate::sketch::Observation::default()
                },
                &mut crate::sketch::OperationPeaks::default(),
            ));
        }
        let opened = sched.refit_siblings_of(&key, now(6), None);
        assert!(
            !opened.is_empty(),
            "expected_cpu change must trigger rescan"
        );
        let after = sched.operations().get(op_key).expect("op");
        assert_eq!(after.reservation, res_before);
        assert!(after.expected_cpu_millicores < expected_before);
        assert_eq!(after.expected_cpu_millicores, 1_000);
        assert!(
            sched.queue.pending_block(after).is_none(),
            "expected_cpu change must void the stale block reason"
        );
        assert!(sched.queue.take_unreasoned().contains(&op_key));
    }

    /// Admits `name` at `second` for `target`, reserving `memory_gib` when given.
    fn admit_target(
        sched: &mut Scheduler,
        second: u64,
        name: &str,
        target: &str,
        priority: i32,
        memory_gib: Option<u64>,
    ) -> OperationKey {
        let mut request = exec_req(name, name.as_bytes(), priority);
        request.target = Some(TargetLabel::try_new(target).expect("target"));
        if let Some(memory_gib) = memory_gib {
            request.platform_properties.insert(
                property::MEMORY_KB.to_owned(),
                (memory_gib * 1024 * 1024).to_string(),
            );
        }
        sched
            .execute(now(second), request, &mut Effects::new())
            .expect("admitted")
    }

    /// Learns `runtime_secs` for `target`, from enough samples to back speculation.
    fn learn_runtime(sched: &mut Scheduler, second: u64, target: &str, runtime_secs: u64) {
        let samples = sched.policy().actions.headroom.min_backfill_samples.get();
        let durations = sched.learned.histories_mut().durations_mut();
        for _ in 0..samples {
            durations.record(target, "Rustc", runtime_secs * 1_000, now(second).wall);
        }
    }

    /// Replaces the `//app:history` memory history with `peak_gib` peaks and runs the refit and
    /// the post-refit dispatch it opens, as a history change at `Executed` does.
    fn refit_history_to(
        sched: &mut Scheduler,
        key: &crate::sketch::SketchKey,
        second: u64,
        peak_gib: u64,
    ) {
        let sketch = sched.learned.histories_mut().resource_mut();
        sketch.clear();
        assert!(sketch.observe(
            key.clone(),
            &crate::sketch::Observation {
                peak_memory_kb: peak_gib * 1024 * 1024,
                now_s: second,
                ..crate::sketch::Observation::default()
            },
            &mut crate::sketch::OperationPeaks::default(),
        ));
        let opened = sched.refit_siblings_of(key, now(second), None);
        sched.dispatch_fleets(opened, now(second), &mut Effects::new());
    }

    /// Where the fill leased to a held head's shadow sits once a refit shrinks the head.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Fill {
        /// The refitted head fits beside the fill once the 20 s blocker ends.
        Beside,
        /// The fill holds resources the refitted head needs once the 20 s blocker ends.
        InTheWay,
    }

    #[test]
    fn a_refit_reprojects_the_held_head_shadow_and_its_leases() {
        for fill in [Fill::Beside, Fill::InTheWay] {
            refit_under_a_lease(fill);
        }
    }

    /// A 128 GiB worker runs a 100 s and a 20 s 32 GiB blocker; a 120 GiB head holds it until
    /// both end, and a 16 GiB fill is leased to that 100 s shadow. A refit shrinks the head: its
    /// shadow is projected again with its own lease left out, since the head may revoke it, so it
    /// moves to the 20 s blocker's end, and the fill's lease ends by it.
    fn refit_under_a_lease(fill_fit: Fill) {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let (key, second) = seed_memory_history(&mut sched, 100);
        register_memory_worker(&mut sched, "small", 1, 128);
        for (target, runtime_secs) in [("//app:long", 100), ("//app:short", 20), ("//app:fill", 50)]
        {
            learn_runtime(&mut sched, second, target, runtime_secs);
        }
        for (name, target) in [
            ("operations/long", "//app:long"),
            ("operations/short", "//app:short"),
        ] {
            admit_target(&mut sched, second, name, target, 100, Some(32));
        }
        let head = admit_target(
            &mut sched,
            second,
            "operations/head",
            "//app:history",
            100,
            None,
        );
        let op = sched.operations().get(head).expect("head");
        assert_eq!(
            op.reservation.memory,
            Bytes::gib(120),
            "needs both blockers gone"
        );
        let entry = QueueKey::new(op.priority, op.seq, head);
        let fill = admit_target(
            &mut sched,
            second,
            "operations/fill",
            "//app:fill",
            10,
            Some(16),
        );
        let lease = |sched: &Scheduler| {
            let attempts = sched.attempts();
            attempts
                .get(attempts.active_for_operation(fill).expect("fill runs"))
                .and_then(crate::Attempt::backfill_lease)
                .map(|lease| lease.shadow)
        };
        let at = |secs: u64| Some(now(second).tick + Duration::from_secs(secs));
        assert_eq!(sched.queue().backfill_shadow(0, entry), at(100));
        assert_eq!(lease(&sched), at(100));

        let (peak_gib, refitted_gib) = match fill_fit {
            Fill::Beside => (60, 72),
            Fill::InTheWay => (75, 90),
        };
        refit_history_to(&mut sched, &key, second, peak_gib);
        assert_eq!(
            sched
                .operations()
                .get(head)
                .expect("head")
                .reservation
                .memory,
            Bytes::gib(refitted_gib),
            "{fill_fit:?}"
        );
        assert_eq!(
            sched.queue().backfill_shadow(0, entry),
            at(20),
            "{fill_fit:?}: the shadow is projected again for the new reservation"
        );
        assert_eq!(
            lease(&sched),
            at(20),
            "{fill_fit:?}: the fill's lease ends by the new shadow"
        );
    }

    #[test]
    fn a_raised_reservation_replans_the_hold_in_the_post_refit_dispatch() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let (key, second) = seed_memory_history(&mut sched, 40);
        for (target, runtime_secs) in [
            ("//app:soon", 50),
            ("//app:late", 300),
            ("//app:other", 100),
        ] {
            learn_runtime(&mut sched, second, target, runtime_secs);
        }
        register_memory_worker(&mut sched, "small", 1, 128);
        admit_target(
            &mut sched,
            second,
            "operations/soon",
            "//app:soon",
            100,
            Some(64),
        );
        admit_target(
            &mut sched,
            second,
            "operations/late",
            "//app:late",
            100,
            Some(40),
        );
        register_memory_worker(&mut sched, "small", 2, 128);
        admit_target(
            &mut sched,
            second,
            "operations/other",
            "//app:other",
            100,
            Some(100),
        );
        let workers = |sched: &Scheduler, name: &str| {
            let (operation, _) = sched
                .operations()
                .iter()
                .find(|(_, op)| op.name.as_str() == name)
                .expect("operation");
            let attempts = sched.attempts();
            attempts
                .get(attempts.active_for_operation(operation).expect("running"))
                .expect("attempt")
                .worker
        };
        let (first, second_worker) = (
            workers(&sched, "operations/soon"),
            workers(&sched, "operations/other"),
        );
        assert_eq!(workers(&sched, "operations/late"), first);
        assert_ne!(first, second_worker);
        let head = admit_target(
            &mut sched,
            second,
            "operations/head",
            "//app:history",
            100,
            None,
        );
        let pin = |sched: &Scheduler| {
            sched
                .queue()
                .headrooms(0)
                .find_map(|(holder, worker)| (holder.key == head).then_some(worker))
        };
        assert_eq!(
            pin(&sched),
            Some(first),
            "48 GiB fit once the 50 s action ends"
        );

        refit_history_to(&mut sched, &key, second, 100);
        assert_eq!(
            sched
                .operations()
                .get(head)
                .expect("head")
                .reservation
                .memory,
            Bytes::gib(120)
        );
        assert_eq!(
            pin(&sched),
            Some(second_worker),
            "at 120 GiB the first worker drains at 300 s, the second at 100 s"
        );
    }

    #[test]
    fn a_lowered_history_lowers_a_queued_sibling_on_its_next_refit() {
        // The history is replaced by a smaller one, as when its larger samples age out, and the
        // family is refitted.
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let (key, second) = seed_memory_history(&mut sched, 100);
        let reservation = fit_history_action(&mut sched, second, "operations/released");
        assert_eq!(reservation.memory, Bytes::gib(120));
        let sketch = sched.learned.histories_mut().resource_mut();
        sketch.clear();
        assert!(sketch.observe(
            key.clone(),
            &crate::sketch::Observation {
                peak_memory_kb: 40 * 1024 * 1024,
                now_s: second,
                ..crate::sketch::Observation::default()
            },
            &mut crate::sketch::OperationPeaks::default(),
        ));
        let _opened = sched.refit_siblings_of(&key, now(second), None);
        let (_, op) = sched
            .operations()
            .iter()
            .find(|(_, op)| op.name.as_str() == "operations/released")
            .expect("sibling");
        assert_eq!(
            op.reservation.memory,
            Bytes::gib(48),
            "the reservation follows its history down, never floored by the last fit"
        );
    }

    #[test]
    fn a_clamped_familys_unchanged_siblings_are_skipped() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 64, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let (_, second) = seed_memory_history(&mut sched, 100);
        let mut request = exec_req("operations/clamped", b"clamped", 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let operation = sched
            .execute(now(second), request, &mut Effects::new())
            .expect("admitted");
        assert_eq!(
            sched
                .operations()
                .get(operation)
                .expect("op")
                .reservation
                .memory,
            Bytes::gib(64)
        );
        assert_eq!(
            sched.profile(operation).expect("profile").requested.memory,
            Bytes::gib(64),
            "the profile keeps the request the fit was asked for: history bounded by the ceiling"
        );
        assert!(
            sched
                .refit_from(operation, now(second), Refit::IfRequestChanged)
                .is_none(),
            "an unchanged history must not refit a clamped sibling"
        );
    }

    #[test]
    fn escalation_weighs_every_admitted_fleet_not_the_narrowed_ones() {
        // `unobserved` is an undeclared 64 GiB fleet whose 80 GiB worker leaves it sized by its
        // estimate; `observed` advertises 120 GiB. A 126 GiB demand narrows the action to the
        // unobserved fleet, where it runs at 64 GiB. A kill there must escalate onto the 120 GiB
        // fleet rather than end at the narrowed fleet's ceiling.
        let cat = FleetCatalog::try_new(vec![
            fleet_props("unobserved", 64, None),
            fleet_props("observed", 128, None),
        ])
        .expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let unobserved = sched
            .register(
                now(1),
                worker_reg("unobserved", "i-unobserved", 1, 16_000, 80, 100),
                &mut out,
            )
            .expect("unobserved worker");
        sched
            .register(
                now(1),
                worker_reg("observed", "i-observed", 2, 16_000, 120, 100),
                &mut out,
            )
            .expect("observed worker");
        let (_, second) = seed_memory_history(&mut sched, 126);
        out.clear();
        let mut request = exec_req("operations/escalates", b"escalates", 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let operation = sched
            .execute(now(second), request, &mut out)
            .expect("admitted");
        let (placed_on, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        assert_eq!(placed_on, unobserved);
        assert_eq!(
            sched
                .operations()
                .get(operation)
                .expect("op")
                .reservation
                .memory,
            Bytes::gib(64)
        );
        kill_for_memory(
            &mut sched,
            unobserved,
            attempt_id,
            Some(Bytes::gib(70)),
            second,
        );
        let op = sched.operations().get(operation).expect("op");
        assert!(!op.stage.is_terminal(), "learned demand must not end it");
        assert_eq!(
            op.escalated_memory,
            Bytes::gib(120),
            "escalated to the 120 GiB fleet, past the narrowed fleet's ceiling"
        );
        assert_eq!(op.reservation.memory, Bytes::gib(120));
        assert!(op.candidates.contains(1), "{:?}", op.candidates);
    }

    #[test]
    fn a_fleet_that_grows_to_hold_a_client_floor_is_admitted() {
        let mut arm = fleet_props("arm", 64, None);
        arm.set_instance_types(Arc::new([InstanceType::try_new(R7GD).expect("type")]));
        let cat =
            FleetCatalog::try_new(vec![arm, fleet_props("large", 128, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut request = exec_req("operations/floor", b"floor", 100);
        request.platform_properties.insert(
            property::MEMORY_KB.to_owned(),
            (100_u64 * 1024 * 1024).to_string(),
        );
        let operation = sched
            .execute(now(1), request, &mut Effects::new())
            .expect("admitted");
        assert_eq!(
            sched
                .operations()
                .get(operation)
                .expect("op")
                .candidates
                .iter()
                .collect::<Vec<_>>(),
            [1],
            "the 64 GiB estimate cannot hold a 100 GiB floor"
        );
        let mut out = Effects::new();
        let arm_worker = sched
            .register(now(2), large_worker("i-arm", 1), &mut out)
            .expect("arm worker");
        let op = sched.operations().get(operation).expect("op");
        assert!(op.candidates.contains(0), "{:?}", op.candidates);
        assert_eq!(op.stage, OperationStage::Running);
        assert_eq!(
            extract_assign(&out).map(|(worker, ..)| worker),
            Some(arm_worker)
        );
    }

    #[test]
    fn a_keepalive_refit_that_narrows_a_shadowed_head_releases_its_backfill_at_once() {
        let cat = two_fleet_catalog();
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-small", 1, 16_000, 8, 100);
        reg.max_inflight = NonZeroU32::new(2);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        let mut backfill = exec_req("operations/backfill", b"backfill", 100);
        backfill.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        sched.execute(now(2), backfill, &mut out).expect("backfill");
        let (_, attempt, attempt_id, _) = extract_assign(&out).expect("backfill assigned");
        sched.on_worker(
            now(2),
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            &mut out,
        );
        sched.on_worker(now(3), worker, WorkerEvent::EffectiveSlots(0), &mut out);
        let mut head = exec_req("operations/head", b"head", 200);
        head.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let operation = sched.execute(now(3), head, &mut out).expect("head");
        let queued = sched.operations().get(operation).expect("head queued");
        assert_eq!(queued.candidates.iter().collect::<Vec<_>>(), [0, 1]);
        let entry = crate::queue::QueueKey::new(queued.priority, queued.seq, operation);
        sched.queue.hold_headroom(0, entry, worker, None);
        sched.queue.record_backfill_shadow(0, entry, now(8).tick);
        sched.attempts.set_backfill_lease(
            attempt,
            Some(BackfillLease {
                holder: operation,
                shadow: now(8).tick,
            }),
        );
        out.clear();
        sched.on_worker(
            now(4),
            worker,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                load: None,
                inflight: vec![crate::attempts::AttemptUsageUpdate {
                    attempt_id,
                    cpu_millicores: 0,
                    memory: Bytes::gib(20),
                }],
                attempt_cpu: None,
            },
            &mut out,
        );
        assert_eq!(
            sched
                .operations()
                .get(operation)
                .expect("head")
                .candidates
                .iter()
                .collect::<Vec<_>>(),
            [1],
            "a 20 GiB live peak narrows the head off the observed 8 GiB fleet"
        );
        assert_eq!(
            sched
                .attempts()
                .get(attempt)
                .expect("backfill")
                .backfill_lease(),
            None,
            "the released backfill worker is flushed in the same keepalive"
        );
    }

    #[test]
    fn a_refit_that_lowers_a_reservation_places_it_on_an_idle_other_fleet() {
        let cat = FleetCatalog::try_new(vec![
            fleet_props("x", 128, None),
            fleet_props("y", 128, None),
        ])
        .expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let idle = sched
            .register(now(1), worker_reg("y", "i-y", 1, 16_000, 99, 100), &mut out)
            .expect("y worker");
        let (_, second) = seed_memory_history(&mut sched, 100);
        let mut request = exec_req("operations/lowered", b"lowered", 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let operation = sched
            .execute(now(second), request, &mut out)
            .expect("admitted");
        let op = sched.operations().get(operation).expect("op");
        assert_eq!(op.candidates.iter().collect::<Vec<_>>(), [0]);
        assert_eq!(op.reservation.memory, Bytes::gib(120));
        out.clear();
        sched
            .register(
                now(second),
                worker_reg("x", "i-x", 2, 16_000, 90, 100),
                &mut out,
            )
            .expect("x worker");
        let op = sched.operations().get(operation).expect("op");
        assert_eq!(op.reservation.memory, Bytes::gib(99));
        assert_eq!(
            op.stage,
            OperationStage::Running,
            "placed without another event"
        );
        assert_eq!(extract_assign(&out).map(|(worker, ..)| worker), Some(idle));
    }

    #[test]
    fn narrowing_a_queued_head_keeps_its_hold_in_the_fleets_it_keeps() {
        let cat =
            FleetCatalog::try_new(vec![fleet_props("a", 16, None), fleet_props("b", 16, None)])
                .expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let operation = sched
            .execute(
                now(1),
                exec_req("operations/head", b"head", 100),
                &mut Effects::new(),
            )
            .expect("queued");
        let worker = sched
            .register(
                now(2),
                worker_reg("a", "i-tiny", 1, 16_000, 1, 100),
                &mut Effects::new(),
            )
            .expect("worker too small to run it");
        let op = sched.operations().get(operation).expect("op");
        assert_eq!(op.stage, OperationStage::Queued);
        let entry = crate::queue::QueueKey::new(op.priority, op.seq, operation);
        sched.queue.hold_headroom(0, entry, worker, None);
        let kept = FleetSet::try_from_indices([0]).expect("fleet");
        sched
            .operations
            .set_candidates(operation, kept, &mut sched.queue);
        assert_eq!(
            sched.queue.headrooms(0).collect::<Vec<_>>(),
            [(entry, worker)],
            "narrowing must not dequeue the head and drop its hold"
        );
        assert_eq!(
            sched.operations().get(operation).expect("op").candidates,
            kept
        );
    }

    #[test]
    fn a_demand_narrows_to_fleets_still_sized_by_their_estimate() {
        let cat = FleetCatalog::try_new(vec![
            fleet_props("x86", 64, None),
            fleet_props("arm", 63, None),
        ])
        .expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        register_memory_worker(&mut sched, "x86", 1, 62);
        let (_, second) = seed_memory_history(&mut sched, 100);
        let mut request = exec_req("operations/narrowed", b"narrowed", 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let operation = sched
            .execute(now(second), request, &mut Effects::new())
            .expect("admitted");
        let op = sched.operations().get(operation).expect("op");
        assert_eq!(
            op.candidates.iter().collect::<Vec<_>>(),
            [1],
            "x86 is observed at 62 GiB; arm's estimate may be low, so only arm may hold 100 GiB"
        );
    }

    #[test]
    fn a_demand_no_fleet_may_hold_keeps_every_candidate() {
        let cat = FleetCatalog::try_new(vec![
            fleet_props("small", 64, None),
            fleet_props("large", 128, None),
        ])
        .expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        register_memory_worker(&mut sched, "small", 1, 62);
        register_memory_worker(&mut sched, "large", 2, 120);
        let (_, second) = seed_memory_history(&mut sched, 126);
        let reservation = fit_history_action(&mut sched, second, "operations/everywhere");
        assert_eq!(
            reservation.memory,
            Bytes::gib(120),
            "fitted at the largest candidate's usable ceiling, not refused"
        );
    }

    #[test]
    fn completed_cpu_replaces_cold_sibling_reservations_and_preserves_floors() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&catalog, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-burst", 1, 8_000, 16, 100);
        reg.ceilings.cpu_millicores = 8_000;
        reg.max_inflight = NonZeroU32::new(1);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        sched
            .execute(
                now(2),
                exec_req("operations/first", b"first", 100),
                &mut out,
            )
            .expect("first");
        let (_, attempt_key, attempt_id, _) = extract_assign(&out).expect("assigned");
        let before = sched
            .execute(
                now(3),
                exec_req("operations/before", b"before", 100),
                &mut out,
            )
            .expect("before");
        sched.on_worker(
            now(4),
            worker,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                load: None,
                inflight: vec![crate::attempts::AttemptUsageUpdate {
                    attempt_id: attempt_id.clone(),
                    cpu_millicores: 15_000,
                    memory: Bytes::gib(6),
                }],
                attempt_cpu: None,
            },
            &mut out,
        );
        assert_eq!(
            sched
                .attempts()
                .get(attempt_key)
                .expect("attempt")
                .reservation
                .cpu_millicores,
            4_000
        );
        let fresh = fresh_reservation(&mut sched, 4, "operations/fresh");
        assert_eq!(
            sched.operations().get(before).expect("before").reservation,
            fresh,
            "a queued sibling follows the live history exactly as a fresh admission would"
        );
        let after = sched
            .execute(
                now(5),
                exec_req("operations/after", b"after", 100),
                &mut out,
            )
            .expect("after");
        let mut explicit = exec_req("operations/explicit", b"explicit", 100);
        explicit
            .platform_properties
            .insert(property::CPU_COUNT.to_owned(), "5".to_owned());
        let explicit = sched.execute(now(6), explicit, &mut out).expect("explicit");
        sched.workers.set_going_away(worker);
        sched.on_worker(
            now(7),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id,
                usage: AttemptUsage {
                    cpu_time: Some(Duration::from_secs(25)),
                    wall_time: Duration::from_secs(10),
                    peak_memory: Some(Bytes::gib(6)),
                    ..AttemptUsage::default()
                },
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        for key in [before, after] {
            let reservation = sched.operations().get(key).expect("queued").reservation;
            assert_eq!(reservation.cpu_millicores, 3_000);
            assert!(reservation.memory >= Bytes::gib(6));
        }
        let reservation = sched
            .operations()
            .get(explicit)
            .expect("explicit")
            .reservation;
        assert_eq!(reservation.cpu_millicores, 5_000);
        assert!(reservation.memory >= Bytes::gib(6));
    }

    #[test]
    fn inflight_ratchet_updates_queued_sibling_and_releases_exactly() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&catalog, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-live", 1, 8_000, 16, 100);
        reg.ceilings.cpu_millicores = 8_000;
        reg.max_inflight = NonZeroU32::new(1);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        sched
            .execute(
                now(2),
                exec_req("operations/first", b"first", 100),
                &mut out,
            )
            .expect("first");
        let (_, attempt_key, attempt_id, _) = extract_assign(&out).expect("assigned");
        let sibling = sched
            .execute(
                now(3),
                exec_req("operations/sibling", b"sibling", 100),
                &mut out,
            )
            .expect("sibling");
        assert_eq!(
            sched.operations().get(sibling).expect("sibling").stage,
            OperationStage::Queued
        );
        sched.on_worker(
            now(4),
            worker,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                load: None,
                inflight: vec![crate::attempts::AttemptUsageUpdate {
                    attempt_id: attempt_id.clone(),
                    cpu_millicores: 6_000,
                    memory: Bytes::gib(6),
                }],
                attempt_cpu: None,
            },
            &mut out,
        );
        let attempt = sched.attempts().get(attempt_key).expect("active");
        assert_eq!(attempt.reservation.cpu_millicores, 4_000);
        assert_eq!(attempt.reservation.memory, Bytes::gib(6));
        let queued = sched.operations().get(sibling).expect("queued");
        assert_eq!(queued.stage, OperationStage::Queued);
        let queued = queued.reservation;
        let fresh = fresh_reservation(&mut sched, 4, "operations/fresh");
        assert_eq!(queued, fresh, "a queued sibling refits as admission would");
        let reserved = sched
            .workers()
            .get(worker)
            .expect("worker")
            .ledger
            .reserved();
        assert_eq!(reserved.cpu_millicores, 4_000);
        assert_eq!(reserved.memory, Bytes::gib(6));
        sched.workers.set_going_away(worker);
        sched.on_worker(
            now(5),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt_id.clone(),
                usage: AttemptUsage::default(),
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        let reserved = sched
            .workers()
            .get(worker)
            .expect("worker")
            .ledger
            .reserved();
        assert_eq!(reserved.cpu_millicores, 0);
        assert_eq!(reserved.memory, Bytes::new(0));
        assert_eq!(reserved.disk, Bytes::gib(10));
        sched.on_worker(
            now(6),
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            &mut out,
        );
        assert_eq!(
            sched
                .workers()
                .get(worker)
                .expect("worker")
                .ledger
                .reserved(),
            ActionResources::default()
        );
    }

    #[test]
    fn cpu_pressure_decline_waits_for_a_fresh_cool_sample() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&catalog, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-pressure", 1, 8_000, 16, 100);
        reg.ceilings.cpu_millicores = 8_000;
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        sched
            .execute(
                now(2),
                exec_req("operations/running", b"running", 100),
                &mut out,
            )
            .expect("running");
        let (_, _, first, _) = extract_assign(&out).expect("first assignment");
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::Accept {
                attempt_id: first.clone(),
            },
            &mut out,
        );
        out.clear();
        let queued = sched
            .execute(
                now(4),
                exec_req("operations/declined", b"declined", 100),
                &mut out,
            )
            .expect("second");
        let (_, _, second, _) = extract_assign(&out).expect("second assignment");
        out.clear();
        sched.on_worker(
            now(5),
            worker,
            WorkerEvent::Decline {
                attempt_id: second,
                reason: crate::DeclineReason::CpuPressure,
            },
            &mut out,
        );
        assert_eq!(
            requeue_causes(&out),
            [(
                queued,
                RequeueCause::Decline(crate::DeclineReason::CpuPressure)
            )]
        );
        let operation = sched.operations().get(queued).expect("queued");
        assert_eq!(operation.stage, OperationStage::Queued);
        assert_eq!(
            operation.retry_counts,
            crate::operations::RetryCounts::default()
        );
        assert!(
            extract_assign(&out).is_none(),
            "must not immediately retry on a saturated worker"
        );
        out.clear();
        sched.on_worker(
            now(6),
            worker,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                inflight: Vec::new(),
                load: Some(crate::workers::WorkerLoadSnapshot {
                    non_guaranteed_observed_cpu_millicores: 0,
                    observed_cpu_millicores: 1_000,
                    cpu_psi_percent: 0,
                    cpu_saturated: false,
                    reclaimable_cpu_millicores: 5_800,
                    sample_seq: 1,
                    unattributed_cpu_millicores: 0,
                    higher_tier_cpu: None,
                }),
                attempt_cpu: Some(vec![crate::workers::AttemptCpuReport {
                    attempt_id: first,
                    millicores: 1_000,
                    starved: false,
                }]),
            },
            &mut out,
        );
        assert!(
            extract_assign(&out).is_some(),
            "cool heartbeat must resume queued work"
        );
    }

    #[test]
    fn queued_priority_uses_its_cpu_budget_on_a_saturated_worker() {
        for (running_priority, queued_priority, has_floor, dispatches) in [
            (10, 200, true, true),
            (10, 100, true, true),
            (10, 10, true, false),
            (100, 200, true, false),
            (100, 200, false, true),
            (100, 100, true, false),
            (200, 200, true, false),
        ] {
            let catalog = whole_worker_catalog();
            let mut policy = default_policy();
            if !has_floor {
                policy.actions.cold_start.cpu_millicores = NonZeroU32::MIN.saturating_add(14_999);
            }
            let mut sched = make_scheduler(&catalog, policy);
            let mut out = Effects::new();
            let mut reg = worker_reg("small", "i-priority", 1, 15_000, 60, 1_000);
            reg.ceilings.cpu_millicores = 15_000;
            let worker = sched.register(now(1), reg, &mut out).expect("worker");
            let mut first = exec_req("operations/running", b"running", running_priority);
            if has_floor {
                first
                    .platform_properties
                    .insert(property::CPU_COUNT.to_owned(), "15".to_owned());
            }
            sched.execute(now(2), first, &mut out).expect("running");
            let (_, _, attempt_id, _) = extract_assign(&out).expect("first assignment");
            out.clear();
            sched.on_worker(
                now(3),
                worker,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
                &mut out,
            );
            let mut next = exec_req("operations/queued", b"queued", queued_priority);
            if !has_floor {
                next.platform_properties
                    .insert(property::CPU_COUNT.to_owned(), "1".to_owned());
            }
            let queued = sched.execute(now(4), next, &mut out).expect("queued");
            assert!(extract_assign(&out).is_none());

            let elastic = !has_floor || running_priority == 10;
            let budget = |tier| crate::TierCpuLoad {
                cpu_psi_percent: None,
                observed_millicores: if tier > running_priority { 0 } else { 14_900 },
                saturated: tier <= running_priority,
                elastic_millicores: if elastic && tier <= running_priority {
                    14_900
                } else {
                    0
                },
            };
            sched.on_worker(
                now(5),
                worker,
                WorkerEvent::KeepAlive {
                    cache: None,
                    memory_capacity: None,
                    inflight: Vec::new(),
                    load: Some(crate::WorkerLoadSnapshot {
                        observed_cpu_millicores: 14_900,
                        non_guaranteed_observed_cpu_millicores: if elastic { 14_900 } else { 0 },
                        cpu_psi_percent: 20,
                        cpu_saturated: true,
                        reclaimable_cpu_millicores: 0,
                        sample_seq: 1,
                        unattributed_cpu_millicores: 0,
                        higher_tier_cpu: Some(crate::HigherTierCpuLoad::new(
                            budget(200),
                            budget(100),
                        )),
                    }),
                    attempt_cpu: Some(vec![crate::workers::AttemptCpuReport {
                        attempt_id,
                        millicores: 14_900,
                        starved: false,
                    }]),
                },
                &mut out,
            );
            assert_eq!(out.iter().any(|effect| matches!(effect, Effect::AssignWorker { operation, .. } if *operation == queued)), dispatches,
                "running priority {running_priority}, incoming priority {queued_priority}, floor {has_floor}");
        }
    }

    #[test]
    fn queued_gates_borrow_cpu_from_a_whole_worker_background_floor() {
        for explicit_gate_floor in [false, true] {
            let catalog = whole_worker_catalog();
            let mut policy = default_policy();
            policy.actions.cpu.headroom_percent = 5;
            policy.actions.cold_start.cpu_millicores = NonZeroU32::MIN.saturating_add(5_999);
            let mut sched = make_scheduler(&catalog, policy);
            let mut out = Effects::new();
            let mut reg = worker_reg("small", "i-floor", 1, 15_000, 60, 1_000);
            reg.ceilings.cpu_millicores = 15_000;
            let worker = sched.register(now(1), reg, &mut out).expect("worker");
            let mut background = exec_req("operations/background", b"background", 10);
            background
                .platform_properties
                .insert(property::CPU_COUNT.to_owned(), "15".to_owned());
            let background = sched
                .execute(now(2), background, &mut out)
                .expect("background");
            let attempt_id = out
                .iter()
                .find_map(|effect| match effect {
                    Effect::AssignWorker {
                        operation,
                        attempt_id,
                        reservation,
                        ..
                    } if *operation == background && reservation.cpu_millicores == 15_000 => {
                        Some(attempt_id.clone())
                    }
                    _ => None,
                })
                .expect("background assigned its requested size");

            out.clear();
            sched.on_worker(
                now(3),
                worker,
                WorkerEvent::Accept {
                    attempt_id: attempt_id.clone(),
                },
                &mut out,
            );
            let mut gate = exec_req("operations/gate", b"gate", 200);
            if explicit_gate_floor {
                gate.platform_properties
                    .insert(property::CPU_MILLICORES.to_owned(), "6000".to_owned());
            }
            let gate = sched.execute(now(3), gate, &mut out).expect("gate");
            assert_eq!(
                sched.operations().get(gate).expect("gate").stage,
                OperationStage::Queued
            );
            // The background attempt counts what it is expected to use, all 15,000, until a report
            // measures it; pressure blocks the gate whatever the measurement says.
            for (time, measured, saturated) in [
                (4, None, false),
                (5, Some(7_500), true),
                (6, Some(7_500), false),
            ] {
                let attempt_cpu: Vec<_> = measured
                    .into_iter()
                    .map(|millicores| crate::workers::AttemptCpuReport {
                        attempt_id: attempt_id.clone(),
                        millicores,
                        starved: false,
                    })
                    .collect();
                let load = crate::workers::WorkerLoadSnapshot {
                    non_guaranteed_observed_cpu_millicores: 7_500,
                    observed_cpu_millicores: 7_500,
                    cpu_psi_percent: if saturated { 20 } else { 0 },
                    cpu_saturated: saturated,
                    reclaimable_cpu_millicores: if saturated { 0 } else { 6_750 },
                    sample_seq: time,
                    unattributed_cpu_millicores: 0,
                    higher_tier_cpu: None,
                };
                let ev = WorkerEvent::KeepAlive {
                    cache: None,
                    memory_capacity: None,
                    inflight: Vec::new(),
                    load: Some(load),
                    attempt_cpu: Some(attempt_cpu),
                };
                sched.on_worker(now(time), worker, ev, &mut out);
                if measured.is_none() || saturated {
                    assert!(extract_assign(&out).is_none(), "must prevent borrowing");
                }
            }
            assert!(
                out.iter().any(|effect| matches!(effect,
                    Effect::AssignWorker { operation, guaranteed, .. }
                        if *operation == gate && *guaranteed == explicit_gate_floor
                )),
                "fresh load must admit the gate without evicting background work"
            );
            let worker = sched.workers.get(worker).expect("worker");
            assert_eq!(worker.ledger.reserved().cpu_millicores, 21_000);
            assert_eq!(
                worker.guaranteed_cpu_millicores(),
                if explicit_gate_floor { 6_000 } else { 0 }
            );
            assert_eq!(worker.inflight_attempts, 2);
        }
    }

    #[test]
    fn interactive_cpu_floor_dispatches_using_measured_slack() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&catalog, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-floor", 1, 8_000, 16, 100);
        reg.ceilings.cpu_millicores = 8_000;
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        sched
            .execute(
                now(2),
                exec_req("operations/running", b"running", 100),
                &mut out,
            )
            .expect("running");
        let (_, _, running, _) = extract_assign(&out).expect("running assigned");
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                inflight: Vec::new(),
                load: Some(crate::workers::WorkerLoadSnapshot {
                    non_guaranteed_observed_cpu_millicores: 0,
                    observed_cpu_millicores: 1_000,
                    cpu_psi_percent: 0,
                    cpu_saturated: false,
                    reclaimable_cpu_millicores: 5_800,
                    sample_seq: 1,
                    unattributed_cpu_millicores: 0,
                    higher_tier_cpu: None,
                }),
                attempt_cpu: Some(vec![crate::workers::AttemptCpuReport {
                    attempt_id: running,
                    millicores: 1_000,
                    starved: false,
                }]),
            },
            &mut out,
        );
        let mut request = exec_req("operations/floor", b"floor", 100);
        request
            .platform_properties
            .insert(property::CPU_COUNT.to_owned(), "5".to_owned());
        let key = sched.execute(now(4), request, &mut out).expect("floor");
        let operation = sched.operations().get(key).expect("operation");
        assert!(operation.has_explicit_cpu_floor);
        assert_eq!(operation.stage, OperationStage::Running);
    }

    #[test]
    fn unseen_test_target_does_not_inherit_another_targets_oom() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let worker = sched
            .register(
                now(1),
                worker_reg("small", "i-test", 1, 16_000, 128, 100),
                &mut out,
            )
            .expect("worker");
        let mut huge = exec_req("operations/huge", b"huge", 100);
        huge.target = Some(TargetLabel::try_new("//a:huge_test").expect("target"));
        huge.mnemonic = Some(Mnemonic::try_new("TestRunner").expect("mnemonic"));
        sched.execute(now(2), huge, &mut out).expect("huge");
        let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id,
                usage: AttemptUsage {
                    peak_memory: Some(Bytes::gib(122)),
                    ..AttemptUsage::default()
                },
                termination: Termination::Killed(KillCause::Oom),
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        let mut tiny = exec_req("operations/tiny", b"tiny", 100);
        tiny.target = Some(TargetLabel::try_new("//b:tiny_rustfmt_test").expect("target"));
        tiny.mnemonic = Some(Mnemonic::try_new("TestRunner").expect("mnemonic"));
        let key = sched.execute(now(4), tiny, &mut out).expect("tiny");
        let reservation = sched.operations().get(key).expect("tiny").reservation;
        assert_eq!(
            reservation.memory,
            Bytes::gib(4),
            "unseen target must use cold start even after a 122 GiB OOM"
        );
        assert_eq!(
            reservation.cpu_millicores, 4_000,
            "cold start must not promote whole-worker CPU"
        );
    }

    /// Records `peak_gib` measured peaks in both half-windows of the `//app:history` history,
    /// returning its key and a second at which both are live.
    fn seed_memory_history(
        sched: &mut Scheduler,
        peak_gib: u64,
    ) -> (crate::sketch::SketchKey, u64) {
        record_memory_history(sched, peak_gib, None)
    }

    /// Records `peak_gib` measured peaks, with an optional kill, in both half-windows of
    /// the `//app:history` history, returning its key and a second at which both are live.
    fn record_memory_history(
        sched: &mut Scheduler,
        peak_gib: u64,
        killed_peak_memory_kb: Option<u64>,
    ) -> (crate::sketch::SketchKey, u64) {
        let key = crate::sketch::SketchKey::for_attempt(Some("//app:history"), Some("Rustc"), "");
        let half = sched.policy().actions.history_window.get().as_secs() / 2;
        let second_half = half * 2 + 10;
        for second in [half + 10, second_half] {
            let resource = sched.learned.histories_mut().resource_mut();
            assert!(resource.observe(
                key.clone(),
                &crate::sketch::Observation {
                    peak_memory_kb: peak_gib * 1024 * 1024,
                    now_s: second,
                    ..crate::sketch::Observation::default()
                },
                &mut crate::sketch::OperationPeaks::default(),
            ));
            if let Some(killed_peak_memory_kb) = killed_peak_memory_kb {
                assert!(resource.observe(
                    key.clone(),
                    &crate::sketch::Observation {
                        ending: crate::sketch::Ending::Killed {
                            resource: KillResource::Memory,
                            exceeded_kb: NonZeroU64::new(killed_peak_memory_kb).expect("nonzero"),
                        },
                        now_s: second,
                        ..crate::sketch::Observation::default()
                    },
                    &mut crate::sketch::OperationPeaks::default(),
                ));
            }
        }
        (key, second_half + 1)
    }

    /// Admits a fresh `//app:history` action named `name` and returns its fitted reservation.
    fn fit_history_action(sched: &mut Scheduler, second: u64, name: &str) -> ActionResources {
        let mut request = exec_req(name, name.as_bytes(), 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let key = sched
            .execute(now(second), request, &mut Effects::new())
            .expect("admitted");
        sched.operations().get(key).expect("operation").reservation
    }

    /// Admits a fresh copy of the default `//app:bin` action named `name` and returns its
    /// reservation: what a refit from the same history must give a live sibling.
    fn fresh_reservation(sched: &mut Scheduler, second: u64, name: &str) -> ActionResources {
        let key = sched
            .execute(
                now(second),
                exec_req(name, name.as_bytes(), 100),
                &mut Effects::new(),
            )
            .expect("admitted");
        sched.operations().get(key).expect("operation").reservation
    }

    /// Registers a worker of `mem_gib` usable memory in `fleet`.
    fn register_memory_worker(sched: &mut Scheduler, fleet: &str, seed: u8, mem_gib: u64) {
        let instance = format!("i-{fleet}-{seed}");
        sched
            .register(
                now(1),
                worker_reg(fleet, &instance, seed, 16_000, mem_gib, 100),
                &mut Effects::new(),
            )
            .expect("worker");
    }

    /// The persisted record of `key`'s resident history, as the controller would write it.
    fn history_record(
        sched: &mut Scheduler,
        wall: Timestamp,
        key: &crate::sketch::SketchKey,
    ) -> LearnedHistory {
        let sketch = sched.learned.histories_mut().resource_mut();
        let window = sketch.window().as_secs();
        let entry = sketch
            .lookup(key, wall.as_unix_millis() / 1000)
            .expect("history lookup");
        crate::history::resource_record(window, wall.as_unix_millis(), key, &entry)
            .expect("exported history")
    }

    /// The records `sched` has learned since it was built or restored.
    fn learned_records(sched: &mut Scheduler, wall: Timestamp) -> Vec<LearnedHistory> {
        let mut changes = Vec::new();
        sched.learned_history_changes(wall, &mut changes);
        changes
            .into_iter()
            .filter_map(|change| match change {
                LearnedChange::Put(record) => Some(record),
                LearnedChange::Delete(_) => None,
            })
            .collect()
    }

    /// Asserts that both the resident and the exported history keep `peak_gib` measured peaks.
    fn assert_history_keeps_peak(
        sched: &mut Scheduler,
        key: &crate::sketch::SketchKey,
        second: u64,
        peak_gib: u64,
    ) {
        let peak_kb = peak_gib * 1024 * 1024;
        let sketch = sched.learned.histories_mut().resource_mut();
        let entry = sketch.lookup(key, second).expect("history lookup");
        assert_eq!(entry.current.max_memory_kb, peak_kb);
        assert_eq!(entry.previous.max_memory_kb, peak_kb);
        let record = history_record(sched, now(second).wall, key);
        let snapshot = crate::sketch::Snapshot::decode(&record.body[9..], 1)
            .expect("unchanged v1 payload codec");
        let exported = &snapshot.entries[0].1;
        assert_eq!(exported.current.max_memory_kb, peak_kb);
        assert_eq!(exported.previous.max_memory_kb, peak_kb);
    }

    const R7GD: &str = "r7gd.4xlarge";

    /// A homogeneous `r7gd.4xlarge` fleet whose configured estimate is `mem_gib`.
    fn arm_catalog(mem_gib: u64) -> FleetCatalog {
        let mut arm = fleet_props("arm", mem_gib, None);
        arm.set_instance_types(Arc::new([InstanceType::try_new(R7GD).expect("type")]));
        FleetCatalog::try_new(vec![arm]).expect("catalog")
    }

    /// An `r7gd.4xlarge` worker advertising the 122.52 GiB the ARM fleet reported.
    fn large_worker(instance: &str, seed: u8) -> WorkerRegistration {
        let mut registration = worker_reg("arm", instance, seed, 8_000, 1, 100);
        registration.instance_type = Some(Arc::new(InstanceType::try_new(R7GD).expect("type")));
        registration.capacity.memory = Bytes::mib(125_460);
        registration.ceilings.memory = Bytes::mib(125_460);
        registration
    }

    #[test]
    fn fleet_shrink_bounds_the_fit_and_keeps_history() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let (key, second) = seed_memory_history(&mut sched, 64);
        register_memory_worker(&mut sched, "small", 1, 4);
        let fitted = fit_history_action(&mut sched, second, "operations/shrunk");
        assert_eq!(
            fitted.memory,
            Bytes::gib(4),
            "admitted at the smaller worker's ceiling, not refused"
        );
        assert_history_keeps_peak(&mut sched, &key, second, 64);
    }

    /// A `TestRunner` request with no target, keyed by its mnemonic alone.
    fn test_runner_request(name: &str) -> AdmissionRequest {
        let mut request = exec_req(name, name.as_bytes(), 100);
        request.target = None;
        request.mnemonic = Some(Mnemonic::try_new("TestRunner").expect("mnemonic"));
        request
    }

    /// Measured peaks of a natural exit.
    fn exit_usage(memory: Bytes, disk: Bytes) -> AttemptUsage {
        AttemptUsage {
            peak_memory: Some(memory),
            peak_disk: Some(disk),
            wall_time: Duration::from_secs(1),
            ..AttemptUsage::default()
        }
    }

    /// Admits `request` at `second`, then reports its attempt `Executed` with `usage` and
    /// `termination`. Returns the fitted reservation, its worker and its attempt.
    fn admit_and_execute(
        sched: &mut Scheduler,
        second: u64,
        request: AdmissionRequest,
        (usage, termination): (AttemptUsage, Termination),
    ) -> (ActionResources, WorkerKey, AttemptId) {
        let mut out = Effects::new();
        let operation = sched
            .execute(now(second), request, &mut out)
            .expect("admitted");
        let reservation = sched.operations().get(operation).expect("op").reservation;
        let (worker, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        sched.on_worker(
            now(second + 1),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt_id.clone(),
                usage,
                termination,
                side_channel_memory_failure: false,
            }),
            &mut Effects::new(),
        );
        (reservation, worker, attempt_id)
    }

    /// Admits `request` and reports its attempt killed by `cause` with `usage`, then completed,
    /// which returns the disk the killed attempt held.
    fn kill(
        sched: &mut Scheduler,
        second: u64,
        request: AdmissionRequest,
        (usage, cause): (AttemptUsage, KillCause),
    ) {
        let (_, worker, attempt_id) =
            admit_and_execute(sched, second, request, (usage, Termination::Killed(cause)));
        complete_ok(sched, second + 1, worker, attempt_id);
    }

    /// Admits `request` and reports a natural exit with `usage`, then a successful upload.
    fn admit_exit_and_upload(
        sched: &mut Scheduler,
        second: u64,
        request: AdmissionRequest,
        usage: AttemptUsage,
    ) -> ActionResources {
        let (reservation, worker, attempt_id) =
            admit_and_execute(sched, second, request, (usage, Termination::Exited));
        complete_ok(sched, second + 2, worker, attempt_id);
        reservation
    }

    /// Reports `attempt_id` completed with status `OK`, returning the effects.
    fn complete_ok(
        sched: &mut Scheduler,
        second: u64,
        worker: WorkerKey,
        attempt_id: AttemptId,
    ) -> Effects {
        let mut out = Effects::new();
        sched.on_worker(
            now(second),
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            &mut out,
        );
        out
    }

    /// Admits `request` at `second` and returns its fitted reservation.
    fn fitted(sched: &mut Scheduler, second: u64, request: AdmissionRequest) -> ActionResources {
        let operation = sched
            .execute(now(second), request, &mut Effects::new())
            .expect("admitted");
        sched.operations().get(operation).expect("op").reservation
    }

    #[test]
    fn a_mnemonic_kill_above_every_fleet_admits_at_the_ceiling_until_it_ages_out() {
        // A 127 GiB kill on a target-less, mnemonic-level key must not refuse every TestRunner
        // action for the history window: learned demand never refuses (ADR-70). On a key this
        // rarely run the kill's sample is its p95, and no success erases it: it ages out with
        // its half-windows.
        let mut sched = make_scheduler(&arm_catalog(63), default_policy());
        sched
            .register(now(1), large_worker("i-large", 1), &mut Effects::new())
            .expect("large worker");
        let window = sched.policy().actions.history_window.get().as_secs();
        let second = window + 10;
        let oom = AttemptUsage {
            peak_memory: Some(Bytes::gib(127)),
            ..AttemptUsage::default()
        };
        kill(
            &mut sched,
            second,
            test_runner_request("operations/oom"),
            (oom, KillCause::Oom),
        );
        let usage = exit_usage(Bytes::gib(2), Bytes::gib(1));
        let reservation = admit_exit_and_upload(
            &mut sched,
            second + 2,
            test_runner_request("operations/test-runner"),
            usage,
        );
        assert_eq!(
            reservation.memory,
            Bytes::mib(125_460),
            "fitted at the 122.52 GiB usable ceiling"
        );
        assert_eq!(
            reservation.cpu_millicores, 8_000,
            "physical capacity reserves the whole worker's CPU"
        );
        let next = admit_exit_and_upload(
            &mut sched,
            second + 5,
            test_runner_request("operations/next"),
            usage,
        );
        assert_eq!(
            next.memory,
            Bytes::mib(125_460),
            "a success does not erase what the kill proved"
        );
        let _ = admit_exit_and_upload(
            &mut sched,
            second + window,
            test_runner_request("operations/later"),
            usage,
        );
        let aged = fitted(
            &mut sched,
            second + window + 3,
            test_runner_request("operations/aged"),
        );
        assert!(
            aged.memory < Bytes::gib(3),
            "the kill aged out with its half-windows: {aged:?}"
        );
    }

    /// An `//app:bin` request that only an aarch64 fleet admits.
    fn arm_request(name: &str) -> AdmissionRequest {
        let mut request = exec_req(name, name.as_bytes(), 100);
        request
            .platform_properties
            .insert(property::ISA.to_owned(), "aarch64".to_owned());
        request
    }

    /// An x86 fleet with 128 GiB memory and 200 GiB disk, an aarch64 fleet with 60 GiB and
    /// 100 GiB, and one worker of each.
    fn x86_and_arm() -> Scheduler {
        let fleet = |name: &str, isa, memory_gib, disk_gib| {
            FleetProperties::new(
                &FleetName::try_new(name).expect("fleet"),
                isa,
                &"bwrap",
                &"host:test".parse().expect("env"),
                Resources {
                    vcpus: 8,
                    memory: Bytes::gib(memory_gib),
                    disk: Bytes::gib(disk_gib),
                },
                &FleetActionPolicy::default(),
                std::iter::empty(),
            )
        };
        let cat = FleetCatalog::try_new(vec![
            fleet("x86", Isa::X86_64, 128, 200),
            fleet("arm", Isa::Aarch64, 60, 100),
        ])
        .expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        for (fleet, seed, memory_gib, disk_gib) in [("x86", 1, 128, 200), ("arm", 2, 60, 100)] {
            let instance = format!("i-{fleet}");
            sched
                .register(
                    now(1),
                    worker_reg(fleet, &instance, seed, 16_000, memory_gib, disk_gib),
                    &mut Effects::new(),
                )
                .expect("worker");
        }
        sched
    }

    /// Whether `out` assigns `operation` to a worker.
    fn assigns(out: &Effects, operation: OperationKey) -> bool {
        out.iter().any(|effect| {
            matches!(effect, Effect::AssignWorker { operation: assigned, .. } if *assigned == operation)
        })
    }

    /// The resource a history change lowers under a held head.
    #[derive(Clone, Copy, Debug)]
    enum Lowered {
        Memory,
        Disk,
    }

    impl Lowered {
        /// The `//app:bin` family's history: 18 natural exits at [`Self::low`] and one kill at
        /// the family's high peak, which is its p95 while the family holds 19 samples.
        fn history(self, now_s: u64) -> Vec<crate::sketch::Observation> {
            let gib_kb = |gib: u64| gib * 1024 * 1024;
            let resource = match self {
                Self::Memory => KillResource::Memory,
                Self::Disk => KillResource::Disk,
            };
            let low = crate::sketch::Observation {
                peak_memory_kb: gib_kb(20),
                peak_disk_kb: gib_kb(40),
                now_s,
                ..crate::sketch::Observation::default()
            };
            let mut history = vec![low; 18];
            history.push(crate::sketch::Observation {
                ending: crate::sketch::Ending::Killed {
                    resource,
                    exceeded_kb: NonZeroU64::new(self.high().get() / 1024).expect("nonzero"),
                },
                now_s,
                ..crate::sketch::Observation::default()
            });
            history
        }

        /// The lowered resource of `reservation`.
        const fn of(self, reservation: ActionResources) -> Bytes {
            match self {
                Self::Memory => reservation.memory,
                Self::Disk => reservation.disk,
            }
        }

        /// The memory and disk peaks of the family's natural exits.
        fn low() -> AttemptUsage {
            exit_usage(Bytes::gib(20), Bytes::gib(40))
        }

        /// The family's high peak, before headroom.
        fn high(self) -> Bytes {
            match self {
                Self::Memory => Bytes::gib(64),
                Self::Disk => Bytes::gib(150),
            }
        }

        /// GiB of memory and disk of the 100 s blocker, the 20 s blocker and the fill.
        const fn sizes(self, fill: Fill) -> [(u64, u64); 3] {
            match (self, fill) {
                (Self::Memory, Fill::Beside) => [(72, 1), (30, 1), (8, 1)],
                (Self::Memory, Fill::InTheWay) => [(72, 1), (30, 1), (20, 1)],
                (Self::Disk, Fill::Beside) => [(4, 100), (4, 60), (8, 1)],
                (Self::Disk, Fill::InTheWay) => [(4, 100), (4, 60), (8, 30)],
            }
        }
    }

    /// An x86 `name` request for `target` reserving `memory_gib` and `disk_gib`.
    fn targeted_request(
        name: &str,
        target: &str,
        priority: i32,
        (memory_gib, disk_gib): (u64, u64),
    ) -> AdmissionRequest {
        let mut request = exec_req(name, name.as_bytes(), priority);
        request.target = Some(TargetLabel::try_new(target).expect("target"));
        for (key, gib) in [
            (property::MEMORY_KB, memory_gib),
            (property::DISK_KB, disk_gib),
        ] {
            request
                .platform_properties
                .insert(key.to_owned(), (gib * 1024 * 1024).to_string());
        }
        request
    }

    /// Acknowledges every attempt `out` assigns.
    fn accept_assigned(sched: &mut Scheduler, second: u64, out: &Effects) {
        for effect in out {
            if let Effect::AssignWorker {
                worker, attempt_id, ..
            } = effect
            {
                sched.on_worker(
                    now(second),
                    *worker,
                    WorkerEvent::Accept {
                        attempt_id: attempt_id.clone(),
                    },
                    &mut Effects::new(),
                );
            }
        }
    }

    /// Admits `request` at `second` and acknowledges its attempt when it is assigned.
    fn admit_accepted(
        sched: &mut Scheduler,
        second: u64,
        request: AdmissionRequest,
    ) -> OperationKey {
        let mut out = Effects::new();
        let operation = sched
            .execute(now(second), request, &mut out)
            .expect("admitted");
        accept_assigned(sched, second, &out);
        operation
    }

    /// The worker and attempt id of `operation`'s active attempt.
    fn running_attempt(sched: &Scheduler, operation: OperationKey) -> (WorkerKey, AttemptId) {
        let attempts = sched.attempts();
        let attempt = attempts
            .get(attempts.active_for_operation(operation).expect("running"))
            .expect("attempt");
        (attempt.worker, attempt.id.clone())
    }

    /// Reports `operation`'s attempt ended by `termination` with `usage`, returning the effects
    /// after acknowledging what they assign.
    fn report_executed(
        sched: &mut Scheduler,
        second: u64,
        operation: OperationKey,
        (usage, termination): (AttemptUsage, Termination),
    ) -> Effects {
        let (worker, attempt_id) = running_attempt(sched, operation);
        let mut out = Effects::new();
        sched.on_worker(
            now(second),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id,
                usage,
                termination,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        accept_assigned(sched, second, &out);
        out
    }

    /// Reports `operation`'s attempt ended by `termination` at 1 GiB peaks, then uploaded,
    /// returning both events' effects after acknowledging what they assign.
    fn finish(
        sched: &mut Scheduler,
        second: u64,
        operation: OperationKey,
        termination: Termination,
    ) -> Effects {
        let (worker, attempt_id) = running_attempt(sched, operation);
        let usage = exit_usage(Bytes::gib(1), Bytes::gib(1));
        let mut out = report_executed(sched, second, operation, (usage, termination));
        let completed = complete_ok(sched, second, worker, attempt_id);
        accept_assigned(sched, second, &completed);
        for effect in &completed {
            out.push(effect.clone());
        }
        out
    }

    #[test]
    fn a_lowered_history_under_a_held_head_reprojects_its_shadow() {
        for lowered in [Lowered::Memory, Lowered::Disk] {
            history_lowered_under_a_held_head(lowered, Fill::Beside);
        }
    }

    #[test]
    fn a_lowered_history_under_a_held_head_bounds_a_lease_in_its_way() {
        for lowered in [Lowered::Disk, Lowered::Memory] {
            history_lowered_under_a_held_head(lowered, Fill::InTheWay);
        }
    }

    /// One run of [`history_lowered_under_a_held_head`] before its history changes.
    struct HeldHead {
        sched: Scheduler,
        second: u64,
        /// The aarch64 `//app:bin` operation whose natural exit lowers the family's p95.
        low_peak: OperationKey,
        long: OperationKey,
        short: OperationKey,
        head: OperationKey,
        fill: OperationKey,
        sibling: OperationKey,
        x86: WorkerKey,
        entry: QueueKey,
    }

    /// The `//app:bin` family's p95 is a kill's high peak, and an aarch64 `//app:bin` operation
    /// runs on the aarch64 worker. On the x86 worker a 100 s and a 20 s blocker
    /// run, an x86 `//app:bin` head fitted from the high p95 holds the worker until both end, a
    /// fill is leased to that shadow, and a younger x86 `//app:bin` sibling queues.
    fn held_head(lowered: Lowered, fill_fit: Fill) -> HeldHead {
        let mut sched = x86_and_arm();
        let second = 10;
        for (target, runtime_secs) in [("//app:b100", 100), ("//app:b20", 20), ("//app:fill", 50)] {
            learn_runtime(&mut sched, second, target, runtime_secs);
        }
        let family = crate::sketch::SketchKey::for_attempt(Some("//app:bin"), Some("Rustc"), "");
        for observation in lowered.history(second) {
            let sketch = sched.learned.histories_mut().resource_mut();
            assert!(sketch.observe(
                family.clone(),
                &observation,
                &mut crate::sketch::OperationPeaks::default(),
            ));
        }
        let low_peak = admit_accepted(&mut sched, second, arm_request("operations/low-peak"));
        let [long_size, short_size, fill_size] = lowered.sizes(fill_fit);
        let long = admit_accepted(
            &mut sched,
            second,
            targeted_request("operations/b100", "//app:b100", 100, long_size),
        );
        let short = admit_accepted(
            &mut sched,
            second,
            targeted_request("operations/b20", "//app:b20", 100, short_size),
        );
        let head = admit_accepted(
            &mut sched,
            second,
            exec_req("operations/head", b"head", 100),
        );
        let fill = admit_accepted(
            &mut sched,
            second,
            targeted_request("operations/fill", "//app:fill", 10, fill_size),
        );
        let sibling = admit_accepted(
            &mut sched,
            second,
            exec_req("operations/sibling", b"sibling", 100),
        );
        let x86 = running_attempt(&sched, long).0;
        let op = sched.operations().get(head).expect("head");
        let entry = QueueKey::new(op.priority, op.seq, head);
        HeldHead {
            sched,
            second,
            low_peak,
            long,
            short,
            head,
            fill,
            sibling,
            x86,
            entry,
        }
    }

    impl HeldHead {
        /// The lowered resource of `operation`'s reservation.
        fn fitted(&self, lowered: Lowered, operation: OperationKey) -> Bytes {
            let op = self.sched.operations().get(operation).expect("op");
            lowered.of(op.reservation)
        }

        /// The fill's lease deadline, if it holds one.
        fn lease(&self) -> Option<Tick> {
            let attempts = self.sched.attempts();
            attempts
                .get(attempts.active_for_operation(self.fill).expect("fill runs"))
                .and_then(crate::Attempt::backfill_lease)
                .map(|lease| lease.shadow)
        }

        /// The tick `secs` after admission.
        fn at(&self, secs: u64) -> Tick {
            now(self.second).tick + Duration::from_secs(secs)
        }

        /// The worker `operation`'s hold pins on the x86 fleet.
        fn held(&self, operation: OperationKey) -> Option<WorkerKey> {
            let op = self.sched.operations().get(operation).expect("op");
            let entry = QueueKey::new(op.priority, op.seq, operation);
            self.sched.queue().held_by(0, entry)
        }
    }

    /// The aarch64 operation's natural exit is the family's 20th sample, so its p95 falls from
    /// the kill to the natural peaks. Refitted at `Executed`, the head fits once the 20 s blocker
    /// ends, so its shadow and the fill's lease move there, the hold stays, the head starts at
    /// the new shadow, and the sibling succeeds its hold and starts once the 100 s blocker ends.
    fn history_lowered_under_a_held_head(lowered: Lowered, fill_fit: Fill) {
        let mut run = held_head(lowered, fill_fit);
        let case = format!("{lowered:?} with the fill {fill_fit:?}");
        let high = run.fitted(lowered, run.sibling);
        assert!(
            run.fitted(lowered, run.head) == high && high > lowered.high(),
            "{case}: the head and the sibling are fitted from the kill: {high:?}"
        );
        assert_eq!(
            run.held(run.head),
            Some(run.x86),
            "{case}: the head holds x86"
        );
        assert_eq!(
            run.sched.queue().backfill_shadow(0, run.entry),
            Some(run.at(100)),
            "{case}: at the kill's p95 the head needs both blockers gone"
        );
        assert_eq!(
            run.lease(),
            Some(run.at(100)),
            "{case}: the fill is leased to that shadow"
        );
        lower_the_history(&mut run, lowered, &case);
        start_the_head(&mut run, fill_fit, &case);
        let freed = finish(
            &mut run.sched,
            run.second + 110,
            run.long,
            Termination::Exited,
        );
        assert!(
            assigns(&freed, run.sibling),
            "{case}: the sibling starts once x86 has room"
        );
    }

    /// Reports the aarch64 operation's natural exit and checks the refit it triggers at
    /// `Executed`.
    fn lower_the_history(run: &mut HeldHead, lowered: Lowered, case: &str) {
        let out = report_executed(
            &mut run.sched,
            run.second + 5,
            run.low_peak,
            (Lowered::low(), Termination::Exited),
        );
        let refitted = run.fitted(lowered, run.head);
        assert!(
            refitted < lowered.high() && run.fitted(lowered, run.sibling) == refitted,
            "{case}: the head and its sibling follow the history down: {refitted:?}"
        );
        assert!(
            !assigns(&out, run.head) && !assigns(&out, run.sibling),
            "{case}: both still need the 20 s blocker gone"
        );
        assert_eq!(
            run.held(run.head),
            Some(run.x86),
            "{case}: the refit keeps the hold"
        );
        assert_eq!(
            run.sched.queue().backfill_shadow(0, run.entry),
            Some(run.at(20)),
            "{case}: the shadow is projected again for the refitted head"
        );
        assert_eq!(
            run.lease(),
            Some(run.at(20)),
            "{case}: the fill's lease ends by the new shadow"
        );
    }

    /// Ends the 20 s blocker and, when the fill is in the way, revokes it at the new shadow;
    /// the head starts and the sibling succeeds its hold.
    fn start_the_head(run: &mut HeldHead, fill_fit: Fill, case: &str) {
        let second = run.second + 20;
        let ended = finish(&mut run.sched, second, run.short, Termination::Exited);
        let started = match fill_fit {
            Fill::Beside => ended,
            Fill::InTheWay => {
                assert!(
                    !assigns(&ended, run.head),
                    "{case}: the fill still holds the head's room"
                );
                let mut revoked = Effects::new();
                run.sched.on_timer(now(second), &mut revoked);
                assert!(
                    revoked.iter().any(|effect| matches!(
                        effect,
                        Effect::BackfillPreemptions {
                            reason: BackfillStop::Shadow,
                            ..
                        }
                    )),
                    "{case}: the fill is revoked at the new shadow"
                );
                finish(&mut run.sched, second + 1, run.fill, Termination::Cancelled)
            }
        };
        assert!(
            assigns(&started, run.head),
            "{case}: the head starts at its new shadow"
        );
        assert_eq!(
            run.sched.queue().held_by(0, run.entry),
            None,
            "{case}: the hold ends by dispatch"
        );
        assert_eq!(
            run.held(run.sibling),
            Some(run.x86),
            "{case}: the queued sibling takes over the hold"
        );
        if fill_fit == Fill::Beside {
            assert_eq!(
                run.lease(),
                Some(run.at(20)),
                "{case}: the successor's lease never moves later"
            );
        }
    }

    #[test]
    fn a_kill_at_a_fleets_usable_memory_narrows_to_a_larger_fleet() {
        let cat = FleetCatalog::try_new(vec![
            fleet_props("small", 64, None),
            fleet_props("large", 128, None),
        ])
        .expect("catalog");
        for (killed, candidates) in [(true, vec![1]), (false, vec![0, 1])] {
            let mut sched = make_scheduler(&cat, default_policy());
            register_memory_worker(&mut sched, "small", 1, 60);
            register_memory_worker(&mut sched, "large", 2, 128);
            let killed_peak = killed.then_some(60 * 1024 * 1024);
            let (_, second) = record_memory_history(&mut sched, 60, killed_peak);
            let mut request = exec_req("operations/narrowed", b"narrowed", 100);
            request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
            let operation = sched
                .execute(now(second), request, &mut Effects::new())
                .expect("admitted");
            let op = sched.operations().get(operation).expect("op");
            assert_eq!(
                op.candidates.iter().collect::<Vec<_>>(),
                candidates,
                "a kill at 60 GiB needs more than the 60 GiB fleet; a measured 60 GiB fits it"
            );
        }
    }

    #[test]
    fn a_policy_ceiling_below_the_demand_clamps_on_a_fleet_that_holds_it() {
        let cat = FleetCatalog::try_new(vec![fleet_props("capped", 64, Some(4))]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        register_memory_worker(&mut sched, "capped", 1, 64);
        let (_, second) = seed_memory_history(&mut sched, 50);
        let fitted = fit_history_action(&mut sched, second, "operations/capped");
        assert_eq!(fitted.memory, Bytes::gib(4));
    }

    #[test]
    fn history_within_an_advertised_fleet_is_admitted_with_headroom() {
        let mut sched = make_scheduler(&arm_catalog(63), default_policy());
        sched
            .register(now(1), large_worker("i-large", 1), &mut Effects::new())
            .expect("large worker");
        let (_, second) = seed_memory_history(&mut sched, 100);
        let fitted = fit_history_action(&mut sched, second, "operations/fits");
        assert_eq!(
            fitted.memory,
            Bytes::gib(120),
            "100 GiB plus 20% headroom fits the 122.52 GiB worker"
        );
        assert!(
            fitted.cpu_millicores < 8_000,
            "below capacity, no whole-worker CPU: {fitted:?}"
        );
    }

    #[test]
    fn history_narrows_candidates_to_the_fleets_that_hold_it() {
        let cat = FleetCatalog::try_new(vec![
            fleet_props("small", 64, None),
            fleet_props("large", 128, None),
        ])
        .expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        register_memory_worker(&mut sched, "small", 1, 64);
        register_memory_worker(&mut sched, "large", 2, 128);
        let (_, second) = seed_memory_history(&mut sched, 100);
        let mut request = exec_req("operations/narrowed", b"narrowed", 100);
        request.target = Some(TargetLabel::try_new("//app:history").expect("target"));
        let key = sched
            .execute(now(second), request, &mut Effects::new())
            .expect("admitted");
        let op = sched.operations().get(key).expect("operation");
        assert_eq!(op.candidates.iter().collect::<Vec<_>>(), [1]);
        assert_eq!(op.reservation.memory, Bytes::gib(120));
        assert_eq!(sched.profiles.get(&key).expect("profile").fitted_fleet, 1);
    }

    #[test]
    fn restored_history_is_bounded_at_fit_and_kept_unchanged() {
        let large =
            FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("large catalog");
        let mut source = make_scheduler(&large, default_policy());
        let (key, second) = seed_memory_history(&mut source, 64);
        let records = learned_records(&mut source, now(second).wall);
        let small =
            FleetCatalog::try_new(vec![fleet_props("small", 4, None)]).expect("small catalog");
        let mut restored = make_scheduler(&small, default_policy());
        restored
            .restore_learned_history(now(second).wall, &records)
            .expect("restore");
        let fitted = fit_history_action(&mut restored, second, "operations/restored-small");
        assert_eq!(fitted.memory, Bytes::gib(4), "admitted at the ceiling");
        assert_history_keeps_peak(&mut restored, &key, second, 64);
    }

    #[test]
    fn history_restored_at_the_estimate_fits_a_larger_advertised_worker() {
        let mut source = make_scheduler(&arm_catalog(128), default_policy());
        let (key, second) = seed_memory_history(&mut source, 100);
        let records = learned_records(&mut source, now(second).wall);
        // The controller restarts with the 63 GiB estimate before any worker registers.
        let mut restored = make_scheduler(&arm_catalog(63), default_policy());
        restored
            .restore_learned_history(now(second).wall, &records)
            .expect("restore");
        restored
            .register(now(second), large_worker("i-large", 1), &mut Effects::new())
            .expect("large worker");
        let fitted = fit_history_action(&mut restored, second, "operations/after-restore");
        assert!(
            fitted.memory >= Bytes::gib(120),
            "a 100 GiB family must not be fitted from history clamped to the estimate: {fitted:?}"
        );
        assert_history_keeps_peak(&mut restored, &key, second, 100);
    }

    #[test]
    fn losing_the_last_worker_keeps_history_and_the_fit() {
        let mut sched = make_scheduler(&arm_catalog(63), default_policy());
        let mut out = Effects::new();
        let worker = sched
            .register(now(1), large_worker("i-large", 1), &mut out)
            .expect("large worker");
        let (key, second) = seed_memory_history(&mut sched, 100);
        let before = fit_history_action(&mut sched, second, "operations/before-loss");
        assert!(before.memory >= Bytes::gib(120), "{before:?}");

        sched.on_worker_lost(now(second), worker, &mut out);
        sched
            .register(now(second), large_worker("i-large", 2), &mut out)
            .expect("reconnected worker");
        let after = fit_history_action(&mut sched, second, "operations/after-reconnect");
        assert_eq!(
            (after.memory, after.cpu_millicores),
            (before.memory, before.cpu_millicores),
            "reconnecting the last worker changed the fit"
        );
        assert_history_keeps_peak(&mut sched, &key, second, 100);
    }

    #[test]
    fn repeated_memory_kills_keep_learning_and_fitting_within_capacity() {
        for cause in [KillCause::Oom, KillCause::MemoryPressure] {
            let cat =
                FleetCatalog::try_new(vec![fleet_props("small", 128, None)]).expect("catalog");
            let mut sched = make_scheduler(&cat, default_policy());
            let mut out = Effects::new();
            let worker = sched
                .register(
                    now(1),
                    worker_reg("small", "i-cap", 1, 16_000, 60, 100),
                    &mut out,
                )
                .expect("worker");
            for index in 0..4 {
                out.clear();
                let name = format!("operations/kill-{index}");
                let op = sched
                    .execute(
                        now(2 + index),
                        exec_req(&name, name.as_bytes(), 100),
                        &mut out,
                    )
                    .expect("execute");
                let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
                assert!(
                    sched.operations().get(op).expect("op").reservation.memory <= Bytes::gib(60)
                );
                sched.on_worker(
                    now(2 + index),
                    worker,
                    WorkerEvent::Executed(WorkerExecuted {
                        attempt_id: attempt_id.clone(),
                        usage: AttemptUsage {
                            peak_memory: Some(Bytes::gib(122)),
                            ..AttemptUsage::default()
                        },
                        termination: Termination::Killed(cause),
                        side_channel_memory_failure: false,
                    }),
                    &mut out,
                );
                let sketch = sched.learned.histories_mut().resource_mut();
                let key = crate::SketchKey::for_attempt(Some("//app:bin"), Some("Rustc"), "");
                let entry = sketch.lookup(&key, 2 + index).expect("learned");
                assert_eq!(
                    entry.max_memory_kb(),
                    Bytes::gib(122).get() / 1024 + 1,
                    "history keeps the measured kill peak; only the fit is bounded"
                );
                sched.on_worker(
                    now(2 + index),
                    worker,
                    WorkerEvent::Completed(WorkerCompleted {
                        attempt_id,
                        status: CompletionStatus::Ok,
                        execution_timestamps: None,
                    }),
                    &mut out,
                );
            }
        }
    }

    fn whole_worker_catalog() -> FleetCatalog {
        FleetCatalog::try_new(vec![FleetProperties::new(
            &FleetName::try_new("small").expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("env"),
            Resources {
                vcpus: 15,
                memory: Bytes::gib(60),
                disk: Bytes::gib(1_000),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        )])
        .expect("catalog")
    }

    #[test]
    fn whole_worker_head_drains_one_worker_despite_continuous_backfill() {
        for worker_count in [1_u8, 2] {
            let cat = whole_worker_catalog();
            let mut policy = default_policy();
            policy.actions.cold_start.cpu_millicores = NonZeroU32::new(890).expect("cpu");
            policy.actions.cold_start.memory = gang_config::WholeKib::from_units(10 * 1024);
            policy.actions.cold_start.disk = gang_config::WholeKib::from_units(1024 * 1024);
            let mut sched = make_scheduler(&cat, policy);
            let mut out = Effects::new();
            for seed in 1..=worker_count {
                let mut reg =
                    worker_reg("small", &format!("i-drain-{seed}"), seed, 15_000, 60, 1_000);
                reg.ceilings.cpu_millicores = 15_000;
                sched.register(now(1), reg, &mut out).expect("worker");
            }
            let mut initial = Vec::new();
            for index in 0..u32::from(worker_count) * 16 {
                out.clear();
                let name = format!("operations/small-{index}");
                sched
                    .execute(now(2), exec_req(&name, name.as_bytes(), 100), &mut out)
                    .expect("small");
                let (worker, _, attempt, _) = extract_assign(&out).expect("small assigned");
                initial.push((worker, attempt));
            }
            let mut large = exec_req("operations/large", b"large", 200);
            large.platform_properties.insert(
                property::MEMORY_KB.to_owned(),
                (60_u64 * 1024 * 1024).to_string(),
            );
            let large = sched.execute(now(3), large, &mut out).expect("large");
            let protected = initial[0].0;
            let other: Vec<_> = initial
                .iter()
                .filter(|(worker, _)| *worker != protected)
                .cloned()
                .collect();
            for (index, (worker, attempt_id)) in initial
                .into_iter()
                .filter(|(worker, _)| *worker == protected)
                .enumerate()
            {
                out.clear();
                if let Some((other_worker, other_attempt)) = other.get(index) {
                    sched.on_worker(
                        now(4),
                        *other_worker,
                        WorkerEvent::Executed(WorkerExecuted {
                            attempt_id: other_attempt.clone(),
                            usage: AttemptUsage::default(),
                            termination: Termination::Exited,
                            side_channel_memory_failure: false,
                        }),
                        &mut out,
                    );
                }
                sched.on_worker(
                    now(4),
                    worker,
                    WorkerEvent::Executed(WorkerExecuted {
                        attempt_id,
                        usage: AttemptUsage::default(),
                        termination: Termination::Exited,
                        side_channel_memory_failure: false,
                    }),
                    &mut out,
                );
                let name = format!("operations/incoming-{index}");
                let incoming = sched
                    .execute(now(4), exec_req(&name, name.as_bytes(), 100), &mut out)
                    .expect("incoming");
                if index < 15 {
                    assert_eq!(
                        sched
                            .workers()
                            .get(protected)
                            .expect("worker")
                            .inflight_attempts,
                        15 - u32::try_from(index).expect("index"),
                        "backfill must leave one worker draining"
                    );
                    if worker_count == 2 {
                        assert_eq!(
                            sched.operations().get(incoming).expect("incoming").stage,
                            OperationStage::Running,
                            "other worker must keep accepting backfill"
                        );
                    }
                }
            }
            assert_eq!(
                sched.operations().get(large).expect("large").stage,
                OperationStage::Running,
                "whole-worker action must dispatch once small actions release compute"
            );
        }
    }

    #[test]
    fn queued_client_less_expiry_notifies_actor_to_release_operation_state() {
        let cat = two_fleet_catalog();
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let mut request = exec_req("operations/client-less", b"client-less", 100);
        request.initial_watchers = 0;
        let op = sched.execute(now(1), request, &mut out).expect("execute");
        out.clear();
        sched.on_timer(now(601), &mut out);
        assert!(sched.operations().get(op).is_none());
        assert!(
            out.iter().any(|effect| matches!(effect,
                Effect::NotifyWatchers { operation, event: OperationUpdate::Cancelled(_) }
                    if *operation == op
            )),
            "queued expiration must trigger actor terminal cleanup"
        );
    }

    fn assert_gate_precedes_retry(kill: Option<KillCause>) {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let policy = default_policy();
        let mut sched = make_scheduler(&cat, policy);
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-priority", 1, 4_000, 16, 100);
        reg.ceilings.cpu_millicores = 4_000;
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        let background = sched
            .execute(
                now(2),
                exec_req("operations/background", b"background", 0),
                &mut out,
            )
            .expect("background");
        let (_, _, attempt_id, _) = extract_assign(&out).expect("background assigned");
        let gate = sched
            .execute(now(3), exec_req("operations/gate", b"gate", 200), &mut out)
            .expect("gate");
        assert_eq!(
            sched.operations().get(gate).expect("gate").stage,
            OperationStage::Queued
        );
        out.clear();
        if let Some(kill) = kill {
            sched.on_worker(
                now(4),
                worker,
                WorkerEvent::Executed(WorkerExecuted {
                    attempt_id,
                    usage: AttemptUsage::default(),
                    termination: Termination::Killed(kill),
                    side_channel_memory_failure: false,
                }),
                &mut out,
            );
        } else {
            sched.on_worker(
                now(4),
                worker,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id,
                    status: CompletionStatus::Failed(WorkerFailure {
                        code: WorkerFailureCode::Retryable(13),
                        message: "execution failed".to_owned(),
                        details: Vec::new(),
                    }),
                    execution_timestamps: None,
                }),
                &mut out,
            );
        }
        let first = out.iter().find_map(|effect| match effect {
            Effect::AssignWorker { operation, .. } => Some(*operation),
            _ => None,
        });
        assert_eq!(
            first,
            Some(gate),
            "gate must take capacity before retrying background {background:?}"
        );
        assert_eq!(
            sched
                .operations()
                .get(background)
                .expect("background")
                .stage,
            OperationStage::Queued
        );
    }

    #[test]
    fn completion_dispatch_cannot_starve_background_under_continuous_arrivals() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-fair", 1, 8_000, 8, 100);
        reg.max_inflight = Some(NonZeroU32::MIN);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        sched
            .execute(
                now(2),
                exec_req("operations/initial", b"initial", 200),
                &mut out,
            )
            .expect("initial");
        let (_, _, mut attempt_id, _) = extract_assign(&out).expect("initial assignment");
        for priority in [200, 100, 10] {
            for index in 0..2 {
                let name = format!("operations/queued-{priority}-{index}");
                sched
                    .execute(now(2), exec_req(&name, name.as_bytes(), priority), &mut out)
                    .expect("queued");
            }
        }
        let mut counts = [0; 3];
        let mut background_wait = 0;
        for dispatch in 0..140 {
            out.clear();
            sched.on_worker(
                now(3),
                worker,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id,
                    status: CompletionStatus::Ok,
                    execution_timestamps: None,
                }),
                &mut out,
            );
            let assignments: Vec<_> = out
                .iter()
                .filter_map(|effect| match effect {
                    Effect::AssignWorker {
                        operation,
                        attempt_id,
                        ..
                    } => Some((*operation, attempt_id.clone())),
                    _ => None,
                })
                .collect();
            assert_eq!(
                assignments.len(),
                1,
                "completion must immediately reuse the slot"
            );
            let (operation, next_attempt) = &assignments[0];
            attempt_id = next_attempt.clone();
            let priority = sched
                .operations()
                .get(*operation)
                .expect("operation")
                .priority;
            let index = [200, 100, 10]
                .iter()
                .position(|&value| value == priority)
                .expect("tier");
            counts[index] += 1;
            if dispatch == 0 {
                assert_eq!(priority, 200);
            }
            if priority == 10 {
                background_wait = 0;
            } else {
                background_wait += 1;
                assert!(
                    background_wait <= 13,
                    "Background starved at dispatch {dispatch}"
                );
            }
            let name = format!("operations/incoming-{dispatch}");
            sched
                .execute(now(3), exec_req(&name, name.as_bytes(), priority), &mut out)
                .expect("continuous refill");
        }
        assert_eq!(counts, [100, 30, 10]);
    }

    #[test]
    fn empty_preferred_fleet_cannot_starve_fallback_background_via_completion_dispatch() {
        let cat = FleetCatalog::try_new(vec![
            fleet_props("preferred", 8, None),
            fleet_props("fallback", 8, None),
        ])
        .expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("fallback", "i-fallback", 1, 8_000, 8, 100);
        reg.max_inflight = Some(NonZeroU32::MIN);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        let fallback_req = |name: &str, priority: i32| {
            let mut req = exec_req(name, name.as_bytes(), priority);
            req.platform_properties
                .insert(property::FLEET.to_owned(), "fallback".to_owned());
            req
        };
        sched
            .execute(
                now(2),
                exec_req("operations/initial", b"init", 200),
                &mut out,
            )
            .expect("initial");
        let (_, _, mut attempt_id, _) = extract_assign(&out).expect("initial assignment");
        for index in 0..2 {
            let gate = format!("operations/gate-{index}");
            sched
                .execute(now(2), exec_req(&gate, gate.as_bytes(), 200), &mut out)
                .expect("gate");
            let bg = format!("operations/bg-{index}");
            sched
                .execute(now(2), fallback_req(&bg, 10), &mut out)
                .expect("background");
        }
        let mut counts = [0; 2];
        let mut background_wait = 0;
        for dispatch in 0..22 {
            out.clear();
            sched.on_worker(
                now(3),
                worker,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id,
                    status: CompletionStatus::Ok,
                    execution_timestamps: None,
                }),
                &mut out,
            );
            let (operation, next_attempt) = out
                .iter()
                .find_map(|effect| match effect {
                    Effect::AssignWorker {
                        operation,
                        attempt_id,
                        ..
                    } => Some((*operation, attempt_id.clone())),
                    _ => None,
                })
                .expect("reused slot");
            attempt_id = next_attempt;
            let priority = sched.operations().get(operation).expect("op").priority;
            if priority == 10 {
                counts[1] += 1;
                background_wait = 0;
                sched
                    .execute(
                        now(3),
                        fallback_req(&format!("operations/bg-refill-{dispatch}"), 10),
                        &mut out,
                    )
                    .expect("bg refill");
            } else {
                counts[0] += 1;
                background_wait += 1;
                assert!(
                    background_wait <= 10,
                    "empty preferred fleet starved fallback Background at dispatch {dispatch}"
                );
                let name = format!("operations/gate-refill-{dispatch}");
                sched
                    .execute(now(3), exec_req(&name, name.as_bytes(), 200), &mut out)
                    .expect("gate refill");
            }
        }
        assert_eq!(counts, [20, 2]);
    }

    #[test]
    fn blocked_gate_with_single_entry_interactive_refills_cannot_starve_background() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let mut blocked_gate = exec_req("operations/blocked-gate", b"blocked-gate", 200);
        blocked_gate.platform_properties.insert(
            property::MEMORY_KB.to_owned(),
            (16 * 1024 * 1024).to_string(),
        );
        sched
            .execute(now(1), blocked_gate, &mut out)
            .expect("blocked gate");
        let mut reg = worker_reg("small", "i-single-refill", 1, 8_000, 8, 100);
        reg.max_inflight = Some(NonZeroU32::MIN);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        out.clear();
        sched
            .execute(
                now(2),
                exec_req("operations/initial", b"init", 200),
                &mut out,
            )
            .expect("initial");
        let (_, _, mut attempt_id, _) = extract_assign(&out).expect("initial assignment");
        sched
            .execute(
                now(2),
                exec_req("operations/int-0", b"int-0", 100),
                &mut out,
            )
            .expect("single interactive");
        for index in 0..2 {
            let name = format!("operations/bg-{index}");
            sched
                .execute(now(2), exec_req(&name, name.as_bytes(), 10), &mut out)
                .expect("background");
        }
        let mut counts = [0; 2];
        let mut background_wait = 0;
        for dispatch in 0..8 {
            out.clear();
            sched.on_worker(
                now(3),
                worker,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id,
                    status: CompletionStatus::Ok,
                    execution_timestamps: None,
                }),
                &mut out,
            );
            let (operation, next_attempt) = out
                .iter()
                .find_map(|effect| match effect {
                    Effect::AssignWorker {
                        operation,
                        attempt_id,
                        ..
                    } => Some((*operation, attempt_id.clone())),
                    _ => None,
                })
                .expect("reused slot");
            attempt_id = next_attempt;
            let priority = sched.operations().get(operation).expect("op").priority;
            if priority == 10 {
                counts[1] += 1;
                background_wait = 0;
            } else {
                assert_eq!(priority, 100);
                counts[0] += 1;
                background_wait += 1;
                assert!(
                    background_wait <= 3,
                    "single-entry Interactive refills starved Background at dispatch {dispatch}"
                );
            }
            let name = format!("operations/refill-{priority}-{dispatch}");
            sched
                .execute(now(3), exec_req(&name, name.as_bytes(), priority), &mut out)
                .expect("refill");
        }
        assert_eq!(counts, [6, 2]);
    }

    #[test]
    fn execute_refills_cannot_renew_headroom_ahead_of_fair_tiers() {
        for slots in [1, 2] {
            let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
            let mut policy = default_policy();
            policy.actions.cold_start.cpu_millicores = NonZeroU32::new(1_000).expect("cpu");
            policy.actions.cold_start.memory = gang_config::WholeKib::from_units(1024 * 1024);
            let mut sched = make_scheduler(&cat, policy);
            let mut out = Effects::new();
            let mut reg = worker_reg("small", "i-refill", 1, 8_000, 8, 100);
            reg.max_inflight = NonZeroU32::new(slots);
            let worker = sched.register(now(1), reg, &mut out).expect("worker");
            let mut running = Vec::new();
            for slot in 0..slots {
                out.clear();
                let name = format!("operations/initial-{slot}");
                sched
                    .execute(now(2), exec_req(&name, name.as_bytes(), 200), &mut out)
                    .expect("initial");
                running.push(extract_assign(&out).expect("initial assignment").2);
            }
            for priority in [200, 100, 10] {
                for index in 0..2 {
                    let name = format!("operations/queued-{priority}-{index}");
                    sched
                        .execute(now(2), exec_req(&name, name.as_bytes(), priority), &mut out)
                        .expect("queued");
                }
            }
            let mut priorities = Vec::new();
            for dispatch in 0..28 {
                let slot = dispatch % running.len();
                out.clear();
                sched.on_worker(
                    now(3),
                    worker,
                    WorkerEvent::Completed(WorkerCompleted {
                        attempt_id: running[slot].clone(),
                        status: CompletionStatus::Ok,
                        execution_timestamps: None,
                    }),
                    &mut out,
                );
                running[slot] = extract_assign(&out).expect("completion reuses slot").2;
                let priority = out
                    .iter()
                    .find_map(|effect| match effect {
                        Effect::AssignWorker { operation, .. } => Some(
                            sched
                                .operations()
                                .get(*operation)
                                .expect("operation")
                                .priority,
                        ),
                        _ => None,
                    })
                    .expect("assigned priority");
                priorities.push(priority);
                let name = format!("operations/refill-{dispatch}");
                sched
                    .execute(now(3), exec_req(&name, name.as_bytes(), priority), &mut out)
                    .expect("continuous execute refill");
            }
            let round = [
                200, 200, 200, 200, 200, 200, 200, 200, 200, 200, 100, 100, 100, 10,
            ];
            assert_eq!(
                priorities,
                round.repeat(2),
                "execute refills must preserve fair turns with {slots} inflight slots"
            );
        }
    }

    #[test]
    fn generic_retry_yields_to_queued_gate() {
        assert_gate_precedes_retry(None);
    }

    #[test]
    fn escalation_retry_yields_to_queued_gate() {
        assert_gate_precedes_retry(Some(KillCause::Oom));
        assert_gate_precedes_retry(Some(KillCause::DiskPressure));
    }

    #[test]
    fn blocked_fleet_prefix_does_not_starve_another_fleet() {
        let cat = two_fleet_catalog();
        let mut policy = default_policy();
        policy.dispatch_scan_limit = 3;
        let blocked_count = policy.dispatch_scan_limit + 5;
        let mut sched = make_scheduler(&cat, policy);
        let mut out = Effects::new();
        let mut busy = Vec::new();
        for (seed, fleet) in [(1, "small"), (2, "large")] {
            let mut reg = worker_reg(fleet, &format!("i-{fleet}"), seed, 4_000, 8, 100);
            reg.ceilings.cpu_millicores = 4_000;
            let worker = sched.register(now(1), reg, &mut out).expect("worker");
            let name = format!("operations/busy-{fleet}");
            let mut request = exec_req(&name, name.as_bytes(), 100);
            request
                .platform_properties
                .insert(property::FLEET.to_owned(), fleet.to_owned());
            out.clear();
            sched.execute(now(2), request, &mut out).expect("busy");
            let (_, _, attempt_id, _) = extract_assign(&out).expect("assignment");
            busy.push((worker, attempt_id));
        }
        for index in 0..blocked_count {
            let name = format!("operations/blocked-{index}");
            let mut request = exec_req(&name, name.as_bytes(), 200);
            request
                .platform_properties
                .insert(property::FLEET.to_owned(), "small".to_owned());
            sched.execute(now(3), request, &mut out).expect("blocked");
        }
        let mut request = exec_req("operations/ready", b"ready", 100);
        request
            .platform_properties
            .insert(property::FLEET.to_owned(), "large".to_owned());
        let ready = sched.execute(now(3), request, &mut out).expect("ready");
        assert_eq!(sched.queue().len(), blocked_count + 1);
        let (worker, attempt_id) = busy.pop().expect("fleet B attempt");
        out.clear();
        sched.on_worker(
            now(4),
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            &mut out,
        );
        assert!(
            out.iter().any(|effect| matches!(effect,
                Effect::AssignWorker { worker: assigned, operation, .. }
                    if *assigned == worker && *operation == ready
            )),
            "fleet B must dispatch immediately despite fleet A's blocked prefix"
        );
        assert_eq!(sched.queue().len(), blocked_count);
    }

    fn register_upload_worker(sched: &mut Scheduler, out: &mut Effects) -> WorkerKey {
        sched
            .register(
                now(1),
                worker_reg("small", "i-upload", 1, 16_000, 8, 100),
                out,
            )
            .expect("worker")
    }

    fn heartbeat_upload(
        sched: &mut Scheduler,
        worker: WorkerKey,
        key: AttemptKey,
        attempt_id: &AttemptId,
        out: &mut Effects,
    ) {
        for second in 4..=363 {
            out.clear();
            if second == 100 {
                sched.on_worker(
                    now(second),
                    worker,
                    WorkerEvent::Executed(WorkerExecuted {
                        attempt_id: attempt_id.clone(),
                        usage: ok_usage(),
                        termination: Termination::Exited,
                        side_channel_memory_failure: false,
                    }),
                    out,
                );
            }
            sched.on_worker(
                now(second),
                worker,
                WorkerEvent::KeepAlive {
                    cache: None,
                    memory_capacity: None,
                    load: None,
                    inflight: Vec::new(),
                    attempt_cpu: None,
                },
                out,
            );
            sched.on_timer(now(second), out);
            if second < 363 {
                assert!(
                    !out.iter().any(|effect| matches!(effect,
                        Effect::KillWorker { attempt, .. } if *attempt == key
                    )),
                    "upload expired early at {second}"
                );
            }
        }
    }

    #[test]
    fn upload_deadline_retains_disk_until_cleanup_despite_heartbeats() {
        let cat = two_fleet_catalog();
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let worker = register_upload_worker(&mut sched, &mut out);
        let op = sched
            .execute(
                now(2),
                exec_req("operations/upload", b"upload", 100),
                &mut out,
            )
            .expect("execute");
        let (_, key, attempt_id, _) = extract_assign(&out).expect("assign");
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt_id.clone(),
                usage: ok_usage(),
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        assert_eq!(
            sched
                .workers()
                .get(worker)
                .expect("worker")
                .ledger
                .reserved()
                .disk,
            Bytes::gib(10)
        );
        heartbeat_upload(&mut sched, worker, key, &attempt_id, &mut out);
        assert!(
            sched.attempts().get(key).is_some(),
            "upload must retain disk ownership until cleanup acknowledgement"
        );
        let record = sched.workers().get(worker).expect("worker");
        assert_eq!(record.ledger.reserved().disk, Bytes::gib(10));
        assert_eq!(
            sched.operations().get(op).expect("operation").stage,
            OperationStage::Completed
        );
        assert_deadline_effects(&out, key, op);
        out.clear();
        sched.on_worker(
            now(364),
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            &mut out,
        );
        assert!(
            out.is_empty(),
            "late completion must not publish a second terminal outcome"
        );
        assert_eq!(sched.attempts().completed_count(), 0);
        assert!(sched.attempts().get(key).is_none());
        assert_eq!(
            sched
                .workers()
                .get(worker)
                .expect("worker")
                .ledger
                .reserved(),
            ActionResources::default()
        );
    }

    fn evict_cancelled_upload(
        sched: &mut Scheduler,
        worker: WorkerKey,
        op: OperationKey,
        out: &mut Effects,
    ) {
        sched.cancel(now(4), op, out);
        sched.forget_terminal(op);
        let eviction = sched
            .execute(
                now(4),
                exec_req("operations/eviction", b"eviction", 100),
                out,
            )
            .expect("eviction");
        sched.cancel(now(4), eviction, out);
        // Retiring the eviction attempt lets its independent reservation go away.
        let eviction_id = sched
            .attempts()
            .iter()
            .find_map(|(_, a)| (a.operation == eviction).then(|| a.id.clone()))
            .expect("eviction attempt");
        sched.on_worker(
            now(4),
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id: eviction_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            out,
        );
        assert!(
            sched.operations().get(op).is_none(),
            "terminal retention must evict cancelled operation even while upload is pending"
        );
    }

    #[test]
    fn detached_upload_deadlines_hold_disk_without_terminating_a_retry() {
        for cancelled in [false, true] {
            let cat = two_fleet_catalog();
            let mut policy = default_policy();
            policy.completion_timeout = Duration::from_secs(5);
            let mut sched = make_scheduler(&cat, policy);
            let mut out = Effects::new();
            let worker = register_upload_worker(&mut sched, &mut out);
            let op = sched
                .execute(
                    now(2),
                    exec_req("operations/detached", b"detached", 100),
                    &mut out,
                )
                .expect("execute");
            let (_, old_key, old_id, _) = extract_assign(&out).expect("assign");
            out.clear();
            sched.on_worker(
                now(3),
                worker,
                WorkerEvent::Executed(WorkerExecuted {
                    attempt_id: old_id.clone(),
                    usage: AttemptUsage::default(),
                    termination: if cancelled {
                        Termination::Exited
                    } else {
                        Termination::Killed(KillCause::Oom)
                    },
                    side_channel_memory_failure: false,
                }),
                &mut out,
            );
            let retry = sched.attempts().active_for_operation(op);
            if cancelled {
                evict_cancelled_upload(&mut sched, worker, op, &mut out);
            } else {
                assert_ne!(retry, Some(old_key));
                assert!(retry.is_some(), "escalation must start a new attempt");
            }
            out.clear();
            sched.on_worker(
                now(8),
                worker,
                WorkerEvent::KeepAlive {
                    cache: None,
                    memory_capacity: None,
                    load: None,
                    inflight: Vec::new(),
                    attempt_cpu: None,
                },
                &mut out,
            );
            sched.on_timer(now(8), &mut out);
            assert!(sched.attempts().get(old_key).is_some());
            assert!(out.iter().any(|effect| matches!(effect,
                Effect::KillWorker { attempt, reason: KillReason::DeadlineExceeded, .. }
                    if *attempt == old_key
            )));
            assert!(
                !out.iter().any(
                    |e| matches!(e, Effect::NotifyWatchers { operation, .. } if *operation == op)
                ),
                "detached upload timeout must not replace the operation's outcome"
            );
            let expected_disk = if cancelled {
                Bytes::new(0)
            } else {
                Bytes::gib(10)
            };
            let record = sched.workers().get(worker).expect("worker");
            assert_eq!(
                record.ledger.reserved().disk,
                Bytes::new(expected_disk.get() + Bytes::gib(10).get())
            );
            out.clear();
            sched.on_worker(
                now(9),
                worker,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id: old_id,
                    status: CompletionStatus::Ok,
                    execution_timestamps: None,
                }),
                &mut out,
            );
            assert!(sched.attempts().get(old_key).is_none());
            assert_eq!(reserved_disk(&sched, worker), expected_disk);
            assert!(
                out.is_empty(),
                "detached cleanup must not publish another outcome"
            );
            if !cancelled {
                assert_eq!(sched.attempts().active_for_operation(op), retry);
                assert_eq!(
                    sched.operations().get(op).expect("retry operation").stage,
                    OperationStage::Running
                );
            }
        }
    }

    fn reserved_disk(sched: &Scheduler, worker: WorkerKey) -> Bytes {
        let worker = sched.workers().get(worker).expect("worker");
        worker.ledger.reserved().disk
    }

    fn queue_behind_upload(
        sched: &mut Scheduler,
        worker: WorkerKey,
        out: &mut Effects,
    ) -> (AttemptKey, AttemptId, OperationKey) {
        sched
            .execute(now(2), exec_req("operations/upload", b"upload", 100), out)
            .expect("upload");
        let (_, key, attempt_id, _) = extract_assign(out).expect("assignment");
        let queued = sched
            .execute(now(3), exec_req("operations/queued", b"queued", 100), out)
            .expect("queued");
        sched.on_worker(
            now(4),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt_id.clone(),
                usage: AttemptUsage::default(),
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            out,
        );
        (key, attempt_id, queued)
    }

    fn assert_deadline_effects(out: &Effects, key: AttemptKey, op: OperationKey) {
        assert!(out.iter().any(|effect| matches!(effect,
            Effect::KillWorker { attempt, reason: KillReason::DeadlineExceeded, .. }
                if *attempt == key
        )));
        assert!(out.iter().any(|effect| matches!(effect,
            Effect::NotifyWatchers {
                operation,
                event: OperationUpdate::Failed(TerminalFailure::DeadlineExceeded { .. }),
            } if *operation == op
        )));
    }

    fn expire_upload(sched: &mut Scheduler, worker: WorkerKey, key: AttemptKey, out: &mut Effects) {
        let op = sched.attempts().get(key).expect("upload").operation;
        out.clear();
        sched.on_timer(now(364), out);
        assert_deadline_effects(out, key, op);
        assert!(sched.attempts().get(key).is_some());
        assert_eq!(reserved_disk(sched, worker), Bytes::gib(10));
        out.clear();
        sched
            .timers
            .arm(TimerSubject::AttemptDeadline(key), now(365).tick);
        sched.on_timer(now(365), out);
        assert!(out.is_empty(), "duplicate deadline must be stale");
    }

    #[test]
    fn upload_timeout_waits_for_cleanup_before_reusing_disk() {
        enum Cleanup {
            Completed,
            Disconnect,
            WorkerTimeout,
        }
        for cleanup in [
            Cleanup::Completed,
            Cleanup::Disconnect,
            Cleanup::WorkerTimeout,
        ] {
            let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
            let mut policy = default_policy();
            policy.worker_timeout = Duration::from_mins(10);
            let mut sched = make_scheduler(&cat, policy);
            let mut out = Effects::new();
            let worker = sched
                .register(
                    now(1),
                    worker_reg("small", "i-upload", 1, 16_000, 8, 10),
                    &mut out,
                )
                .expect("worker");
            let (key, attempt_id, queued) = queue_behind_upload(&mut sched, worker, &mut out);
            let op = sched.attempts().get(key).expect("upload").operation;
            expire_upload(&mut sched, worker, key, &mut out);
            assert_eq!(
                sched.operations().get(queued).expect("queued").stage,
                OperationStage::Queued
            );
            match cleanup {
                Cleanup::Completed => sched.on_worker(
                    now(366),
                    worker,
                    WorkerEvent::Completed(WorkerCompleted {
                        attempt_id,
                        status: CompletionStatus::Ok,
                        execution_timestamps: None,
                    }),
                    &mut out,
                ),
                Cleanup::Disconnect => sched.on_worker_lost(now(366), worker, &mut out),
                Cleanup::WorkerTimeout => sched.on_timer(now(604), &mut out),
            }
            assert!(sched.attempts().get(key).is_none());
            assert!(
                !out.iter().any(|effect| matches!(effect,
                    Effect::NotifyWatchers { operation, .. } if *operation == op
                )),
                "cleanup must not touch the terminal operation"
            );
            if sched.workers().get(worker).is_none() {
                assert!(
                    !sched
                        .attempts()
                        .iter()
                        .any(|(_, attempt)| attempt.worker == worker)
                );
                sched
                    .register(
                        now(605),
                        worker_reg("small", "i-replacement", 2, 16_000, 8, 10),
                        &mut out,
                    )
                    .expect("replacement");
            }
            let (assigned, _, _, _) = extract_assign(&out).expect("queued work dispatched");
            assert_eq!(
                sched.operations().get(queued).expect("queued").stage,
                OperationStage::Running
            );
            assert_eq!(reserved_disk(&sched, assigned), Bytes::gib(10));
            assert_eq!(sched.attempts().completed_count(), 0);
        }
    }

    #[test]
    fn completion_timeout_never_extends_the_dispatch_budget() {
        let cat = two_fleet_catalog();
        let mut policy = default_policy();
        policy.attempt_budget = Duration::from_secs(5);
        let mut sched = make_scheduler(&cat, policy);
        let mut out = Effects::new();
        let worker = register_upload_worker(&mut sched, &mut out);
        sched
            .execute(
                now(2),
                exec_req("operations/budget", b"budget", 100),
                &mut out,
            )
            .expect("execute");
        let (_, key, id, _) = extract_assign(&out).expect("assign");
        sched.on_worker(
            now(6),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: id,
                usage: ok_usage(),
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        assert_eq!(
            sched.attempts().latest_attempt_deadline(worker),
            Some(now(7).wall)
        );
        out.clear();
        sched.on_timer(now(7), &mut out);
        assert!(sched.attempts().get(key).is_some());
        assert_eq!(reserved_disk(&sched, worker), Bytes::gib(10));
    }

    #[test]
    fn full_lifecycle_early_compute_release_dispatches_before_completed() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();

        // Worker with 6 GiB memory: 4 GiB + 4 GiB > 6 GiB while running, so op2 waits until op1
        // reports Executed (freeing CPU+mem while keeping 10 GiB disk).
        let w = sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 6, 100),
                &mut out,
            )
            .expect("register");
        assert!(out.is_empty());

        let op1 = sched
            .execute(now(2), exec_req("operations/op1", b"op1", 250), &mut out)
            .expect("execute op1");
        assert!(
            out.iter()
                .any(|e| matches!(e, Effect::AuditGateTier(a) if a.priority == 250))
        );
        let (assigned_w, _, att1, weight1) = extract_assign(&out).expect("op1 assigned");
        assert_eq!(
            (assigned_w, weight1),
            (w, CpuWeight::for_priority_and_millicores(250, 4_000))
        );

        out.clear();
        let op2 = sched
            .execute(now(3), exec_req("operations/op2", b"op2", 100), &mut out)
            .expect("execute op2");
        assert_eq!(
            sched.operations().get(op2).expect("op2").stage,
            OperationStage::Queued
        );
        assert!(extract_assign(&out).is_none());

        out.clear();
        let accept = WorkerEvent::Accept {
            attempt_id: att1.clone(),
        };
        sched.on_worker(now(4), w, accept, &mut out);
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::NotifyWatchers { operation, event: OperationUpdate::Executing { .. } }
                if *operation == op1
        )));

        // Executed on op1 frees compute early and dispatches op2 BEFORE Completed, refitted from
        // op1's history; op1 keeps its 10 GiB of disk until Completed.
        out.clear();
        let executed = WorkerEvent::Executed(WorkerExecuted {
            attempt_id: att1.clone(),
            usage: ok_usage(),
            termination: Termination::Exited,
            side_channel_memory_failure: false,
        });
        sched.on_worker(now(6), w, executed, &mut out);
        let reserved = sched.workers().get(w).expect("worker").ledger.reserved();
        let op2_reservation = sched.operations().get(op2).expect("op2").reservation;
        assert_eq!(op2_reservation.cpu_millicores, 1_200);
        assert_eq!(
            (reserved.cpu_millicores, reserved.memory, reserved.disk),
            (
                1_200,
                op2_reservation.memory,
                Bytes::gib(10).saturating_add(op2_reservation.disk)
            )
        );

        let (_, _, att2, weight2) = extract_assign(&out).expect("op2 dispatched on Executed");
        assert_eq!(weight2, CpuWeight::for_priority_and_millicores(100, 1_200));

        out.clear();
        let completed = WorkerEvent::Completed(WorkerCompleted {
            attempt_id: att1,
            status: CompletionStatus::Ok,
            execution_timestamps: Some((now(4).wall, now(6).wall)),
        });
        sched.on_worker(now(7), w, completed, &mut out);
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::NotifyWatchers { operation, event: OperationUpdate::Completed }
                if *operation == op1
        )));
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::RecordObservation(obs) if obs.operation == op1 && obs.worker == w
        )));
        let disk_after = sched.workers().get(w).expect("w").ledger.reserved().disk;
        assert_eq!(disk_after, op2_reservation.disk, "op1's disk is released");

        let mut snap = SchedulerSnapshot::default();
        sched.snapshot(now(8), &mut snap);
        assert_eq!((snap.completed, snap.source_rates.len()), (1, 1));
        assert_eq!(snap.executing[0].expected, Some(Duration::from_secs(2)));

        finish_attempt_ok(&mut sched, w, att2, 8, 9);
        assert_eq!(sched.attempts().completed_count(), 2);

        let mut learned = sched.into_learned();
        let mut changes = Vec::new();
        learned.drain_changes(now(11).wall, &mut changes);
        assert!(!changes.is_empty());
    }

    #[test]
    fn retiring_slots_do_not_accelerate_a_backfill_lease() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-1", 1, 16_000, 8, 100);
        reg.max_inflight = NonZeroU32::new(2);
        let worker = sched.register(now(1), reg, &mut out).unwrap();
        sched
            .execute(
                now(2),
                exec_req("operations/backfill", b"backfill", 100),
                &mut out,
            )
            .unwrap();
        let (_, attempt, attempt_id, _) = extract_assign(&out).expect("backfill assigned");
        sched.on_worker(now(2), worker, WorkerEvent::Accept { attempt_id }, &mut out);
        sched.on_worker(now(3), worker, WorkerEvent::EffectiveSlots(0), &mut out);
        let operation = sched
            .execute(now(3), exec_req("operations/head", b"head", 200), &mut out)
            .unwrap();
        let head = sched.operations().get(operation).expect("head queued");
        let queue_entry = crate::queue::QueueKey::new(head.priority, head.seq, operation);
        sched.queue.hold_headroom(0, queue_entry, worker, None);
        sched.attempts.set_backfill_lease(
            attempt,
            Some(BackfillLease {
                holder: operation,
                shadow: now(8).tick,
            }),
        );
        sched
            .timers
            .arm(TimerSubject::Backfill(attempt), now(8).tick);

        out.clear();
        sched.sync_backfill_worker(worker, now(4));
        sched.on_timer(now(4), &mut out);
        assert!(
            !out.iter()
                .any(|effect| matches!(effect, Effect::KillWorker { .. })),
            "an unavailable slot must not preempt backfill"
        );
        assert!(extract_assign(&out).is_none());
        assert_eq!(
            sched.operations().get(operation).unwrap().stage,
            OperationStage::Queued
        );
    }

    #[test]
    fn capacity_restoration_dispatches_without_a_new_submission() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-1", 1, 16_000, 8, 100);
        reg.max_inflight = Some(NonZeroU32::MIN);
        reg.effective_max_inflight = Some(0);
        let worker = sched.register(now(1), reg, &mut out).expect("register");

        out.clear();
        sched
            .execute(
                now(2),
                exec_req("operations/first", b"first", 100),
                &mut out,
            )
            .unwrap();
        assert!(extract_assign(&out).is_none());
        sched.on_worker(now(3), worker, WorkerEvent::EffectiveSlots(1), &mut out);
        let (_, _, attempt, _) = extract_assign(&out).expect("restoring a slot dispatched work");

        out.clear();
        sched.on_worker(now(4), worker, WorkerEvent::EffectiveSlots(0), &mut out);
        let mut snapshot = SchedulerSnapshot::default();
        sched.snapshot(now(4), &mut snapshot);
        assert_eq!(snapshot.workers[0].max_inflight_actions, Some(0));
        sched
            .execute(
                now(5),
                exec_req("operations/second", b"second", 100),
                &mut out,
            )
            .unwrap();
        finish_attempt_ok(&mut sched, worker, attempt, 6, 7);
        assert_eq!(
            sched.queue().len(),
            1,
            "completion did not make the retiring slot available"
        );

        sched.on_worker(now(8), worker, WorkerEvent::EffectiveSlots(1), &mut out);
        assert!(extract_assign(&out).is_some());
        assert_eq!(sched.queue().len(), 0);
    }

    fn other_build() -> BuildId {
        "zzzzzzzzzzzzzzzz".parse::<BuildId>().expect("build")
    }

    /// A running operation of `build()` that `other_build()` joined, on a worker with room for it.
    fn running_with_joiner(sched: &mut Scheduler, out: &mut Effects) {
        let cat_worker = worker_reg("small", "i-1", 1, 16_000, 8, 100);
        sched.register(now(1), cat_worker, out).expect("register");
        sched
            .execute(now(2), exec_req("operations/a", b"same", 100), out)
            .expect("first submitter");
        assert!(extract_assign(out).is_some(), "the action started");
        let mut joiner = exec_req("operations/a-join", b"same", 100);
        joiner.build = Some(other_build());
        sched.execute(now(3), joiner, out).expect("joiner");
    }

    fn waiting(sched: &Scheduler) -> Vec<BuildWaiting> {
        let mut view = ActionsView::default();
        sched.actions(
            ListingLimits {
                running: 0,
                queued: 0,
            },
            &mut view,
        );
        view.waiting
    }

    fn row(build: BuildId, queued: u32, running: u32) -> BuildWaiting {
        BuildWaiting {
            build,
            queued,
            running,
        }
    }

    #[test]
    fn a_joined_build_waits_on_the_running_action_until_it_detaches() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        running_with_joiner(&mut sched, &mut out);

        assert_eq!(
            waiting(&sched),
            [row(build(), 0, 1), row(other_build(), 0, 1)]
        );

        let key = sched
            .operations()
            .lookup_name(&OperationName::try_new("operations/a").expect("op"))
            .expect("operation");
        sched.unwatch(now(4), key, Some(other_build()), &mut out);
        assert_eq!(
            waiting(&sched),
            [row(build(), 0, 1)],
            "a joiner that left no longer waits"
        );

        sched.unwatch(now(5), key, Some(build()), &mut out);
        assert!(
            waiting(&sched).is_empty(),
            "nobody waits once every stream left"
        );
    }

    #[test]
    fn a_running_action_is_listed_only_while_its_worker_is_heard_within_the_worker_timeout() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut policy = default_policy();
        policy.worker_timeout = Duration::from_secs(10);
        let mut sched = make_scheduler(&cat, policy);
        let mut out = Effects::new();
        let worker = sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("register");
        let op = sched
            .execute(now(2), exec_req("operations/a", b"a", 100), &mut out)
            .expect("execute");
        let (_, _, attempt, _) = extract_assign(&out).expect("assigned");
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt,
            },
            &mut out,
        );

        let listed = |sched: &Scheduler| {
            let mut view = ActionsView::default();
            sched.actions(
                ListingLimits {
                    running: 10,
                    queued: 10,
                },
                &mut view,
            );
            (view.running.len(), view.queued.len())
        };
        assert_eq!(listed(&sched), (1, 0));
        assert_eq!(waiting(&sched), [row(build(), 0, 1)]);

        // A keepalive at t=10 s moves the deadline to t=20 s: nothing happens at t=15 s.
        sched.on_worker(
            now(10),
            worker,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                load: None,
                inflight: Vec::new(),
                attempt_cpu: None,
            },
            &mut out,
        );
        out.clear();
        sched.on_timer(now(15), &mut out);
        assert_eq!(
            listed(&sched),
            (1, 0),
            "a worker heard at t=10 s is live at t=15 s"
        );

        // Silent since t=10 s, the worker is dropped at t=20 s and its action waits again.
        sched.on_timer(now(20), &mut out);
        assert_eq!(
            listed(&sched),
            (0, 1),
            "a silent worker's action is requeued, not listed as running"
        );
        assert_eq!(
            sched.operations().get(op).expect("op").stage,
            OperationStage::Queued
        );
        assert_eq!(
            waiting(&sched),
            [row(build(), 1, 0)],
            "the requeued action is one the build still waits on, now queued"
        );
    }

    #[test]
    fn a_cancelled_action_is_not_waited_on() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let key = sched
            .execute(now(1), exec_req("operations/a", b"a", 100), &mut out)
            .expect("queued");
        assert_eq!(waiting(&sched), [row(build(), 1, 0)]);

        sched.cancel(now(2), key, &mut out);

        assert!(waiting(&sched).is_empty());
    }

    #[test]
    fn an_action_uploading_its_outputs_is_still_running_for_its_build() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let worker = sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("register");
        sched
            .execute(now(2), exec_req("operations/a", b"a", 100), &mut out)
            .expect("execute");
        let (_, _, attempt, _) = extract_assign(&out).expect("assigned");
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt.clone(),
            },
            &mut out,
        );
        sched.on_worker(
            now(4),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt.clone(),
                usage: AttemptUsage::default(),
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        assert_eq!(
            waiting(&sched),
            [row(build(), 0, 1)],
            "the process exited but the build still waits for the outputs"
        );

        sched.on_worker(
            now(5),
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id: attempt,
                status: CompletionStatus::Ok,
                execution_timestamps: Some((now(3).wall, now(4).wall)),
            }),
            &mut out,
        );
        let mut view = ActionsView::default();
        sched.actions(
            ListingLimits {
                running: 10,
                queued: 10,
            },
            &mut view,
        );
        assert!(view.running.is_empty(), "a completed action is not running");
        assert!(view.waiting.is_empty(), "nor does its build wait on it");
    }

    #[test]
    fn a_build_joined_to_a_queued_action_waits_on_it_beyond_the_listing_limit() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let first = sched
            .execute(now(1), exec_req("operations/q0", b"q0", 100), &mut out)
            .expect("q0");
        for (at, name) in [(2, "q1"), (3, "q2")] {
            sched
                .execute(
                    now(at),
                    exec_req(&format!("operations/{name}"), name.as_bytes(), 100),
                    &mut out,
                )
                .expect("queued");
        }
        let mut joiner = exec_req("operations/q0-join", b"q0", 100);
        joiner.build = Some(other_build());
        sched.execute(now(4), joiner, &mut out).expect("joiner");

        let mut view = ActionsView::default();
        sched.actions(
            ListingLimits {
                running: 10,
                queued: 1,
            },
            &mut view,
        );
        assert_eq!(view.queued.len(), 1, "the listing is cut to one row");
        assert_eq!(view.truncated_queued, 2);
        assert_eq!(
            view.waiting,
            [row(build(), 3, 0), row(other_build(), 1, 0)],
            "the joiner's action is not listed, still the build waits on it"
        );

        // One slot: the oldest action, the joined one, starts.
        let mut registration = worker_reg("small", "i-1", 1, 16_000, 8, 100);
        registration.max_inflight = Some(NonZeroU32::new(1).expect("one slot"));
        sched
            .register(now(5), registration, &mut out)
            .expect("register");
        assert!(extract_assign(&out).is_some(), "the joined action started");
        assert_eq!(
            waiting(&sched),
            [row(build(), 2, 1), row(other_build(), 0, 1)]
        );

        sched.unwatch(now(6), first, Some(other_build()), &mut out);
        sched.unwatch(now(7), first, Some(build()), &mut out);
        assert_eq!(
            waiting(&sched),
            [row(build(), 2, 0)],
            "a build with no stream left on an action does not wait on it"
        );
    }

    #[test]
    fn a_retried_stream_of_one_build_waits_once_and_leaves_with_its_last_stream() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        running_with_joiner(&mut sched, &mut out);
        let name = OperationName::try_new("operations/a").expect("op");

        // Bazel's WaitExecution after a dropped Execute stream: a second stream of the same build.
        let key = sched
            .watch(now(4), &name, Some(other_build()))
            .expect("attached to the live operation");
        assert_eq!(
            waiting(&sched),
            [row(build(), 0, 1), row(other_build(), 0, 1)],
            "two streams of one build are one waiter"
        );

        sched.unwatch(now(5), key, Some(other_build()), &mut out);
        assert_eq!(
            waiting(&sched),
            [row(build(), 0, 1), row(other_build(), 0, 1)],
            "the build still has a stream"
        );
        sched.unwatch(now(6), key, Some(other_build()), &mut out);
        assert_eq!(waiting(&sched), [row(build(), 0, 1)]);
    }

    #[test]
    fn dedup_promotes_queued_op_before_worker_registers() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();

        // Admit background opA and interactive opB while no workers exist.
        let op_a = sched
            .execute(now(1), exec_req("operations/a", b"same", 10), &mut out)
            .expect("op_a");
        let op_b = sched
            .execute(now(2), exec_req("operations/b", b"other", 100), &mut out)
            .expect("op_b");

        // Deduplicate onto op_a with gate priority 250 -> promotes op_a ahead of op_b!
        out.clear();
        let dedup = sched
            .execute(now(3), exec_req("operations/a-dup", b"same", 250), &mut out)
            .expect("dedup");
        assert_eq!(dedup, op_a);
        assert!(
            out.iter()
                .any(|e| matches!(e, Effect::AuditGateTier(a) if a.priority == 250))
        );

        let mut view = ActionsView::default();
        sched.actions(
            ListingLimits {
                running: 10,
                queued: 10,
            },
            &mut view,
        );
        assert_eq!(view.queued.len(), 2);
        assert_eq!(view.queued[0].info.op, "operations/a");
        assert_eq!(view.queued[0].info.priority, 250);
        assert_eq!(view.queued[1].info.op, "operations/b");

        // Register a 1-slot worker -> op_a dispatches first with CpuWeight::GATE!
        out.clear();
        let mut reg = worker_reg("small", "i-1", 1, 16_000, 8, 100);
        reg.max_inflight = Some(NonZeroU32::new(1).expect("1"));
        let worker = sched.register(now(4), reg, &mut out).expect("register");
        let (_, _, _, weight) = extract_assign(&out).expect("assigned");
        assert_eq!(weight, CpuWeight::for_priority_and_millicores(250, 4_000));
        assert_eq!(
            sched.operations().get(op_a).expect("op_a").stage,
            OperationStage::Running
        );
        assert_eq!(
            sched.operations().get(op_b).expect("op_b").stage,
            OperationStage::Queued
        );
        assert_eq!(sched.queue().len(), 1);
        assert_eq!(
            sched.queue().fleet_len(0),
            1,
            "promotion must remove the Background entry"
        );
        finish_attempt_ok(
            &mut sched,
            worker,
            extract_assign(&out).expect("assigned").2,
            5,
            6,
        );
        assert!(sched.queue().is_empty());
        assert_eq!(sched.queue().fleet_len(0), 0);
    }

    #[test]
    fn oom_escalation_retries_on_larger_worker_and_fails_past_ceiling() {
        let cat = two_fleet_catalog();
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();

        // Register small (8 GiB) and large (32 GiB) workers.
        let w_small = sched
            .register(
                now(1),
                worker_reg("small", "i-small", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("small");
        let w_large = sched
            .register(
                now(1),
                worker_reg("large", "i-large", 2, 16_000, 32, 100),
                &mut out,
            )
            .expect("large");

        // Op fits preferred small fleet at 4 GiB cold start.
        let op = sched
            .execute(now(2), exec_req("operations/oom", b"oom", 100), &mut out)
            .expect("execute");
        let (w1, _, att1, _) = extract_assign(&out).expect("placed on small");
        assert_eq!(w1, w_small);

        // OOM kill with peak 12 GiB -> exceeds small (8 GiB), escalates to > 12 GiB -> lands on large!
        out.clear();
        sched.on_worker(
            now(3),
            w_small,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: att1,
                usage: AttemptUsage {
                    peak_memory: Some(Bytes::gib(12)),
                    oom_kills: 1,
                    ..AttemptUsage::default()
                },
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        let (w2, _, att2, _) = extract_assign(&out).expect("escalated onto large");
        assert_eq!(w2, w_large);
        assert_eq!(requeue_causes(&out), [(op, RequeueCause::Escalation)]);
        assert!(sched.operations().get(op).expect("op").reservation.memory > Bytes::gib(12));

        // Second OOM with peak 40 GiB > 32 GiB fleet ceiling -> terminal EscalationFailure!
        out.clear();
        sched.on_worker(
            now(4),
            w_large,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: att2,
                usage: AttemptUsage {
                    peak_memory: Some(Bytes::gib(40)),
                    oom_kills: 1,
                    ..AttemptUsage::default()
                },
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::NotifyWatchers {
                operation,
                event: OperationUpdate::Failed(TerminalFailure::Escalation(failure))
            } if *operation == op
                && failure.resource == KillResource::Memory
                && failure.reason == EscalationFailureReason::PeakExceedsCapacity
        )));
    }

    #[test]
    fn worker_loss_exhausts_retries_terminally() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut policy = default_policy();
        policy.actions.max_worker_loss_retries = NonZeroU32::new(1).expect("1");
        let mut sched = make_scheduler(&cat, policy);
        let mut out = Effects::new();

        let w1 = sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("w1");
        let op = sched
            .execute(now(2), exec_req("operations/loss", b"loss", 100), &mut out)
            .expect("execute");
        assert!(extract_assign(&out).is_some());

        // First loss requeues (1 retry allowed).
        out.clear();
        sched.on_worker_lost(now(3), w1, &mut out);
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::NotifyWatchers {
                operation,
                event: OperationUpdate::Queued
            } if *operation == op
        )));
        assert_eq!(
            sched.operations().get(op).expect("op").stage,
            OperationStage::Queued
        );

        // Register second worker -> picks up op -> lose second worker -> exhausts budget!
        out.clear();
        let w2 = sched
            .register(
                now(4),
                worker_reg("small", "i-2", 2, 16_000, 8, 100),
                &mut out,
            )
            .expect("w2");
        assert!(extract_assign(&out).is_some());

        out.clear();
        sched.on_worker_lost(now(5), w2, &mut out);
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::NotifyWatchers {
                operation,
                event: OperationUpdate::Failed(TerminalFailure::WorkerLossExhausted {
                    losses: 1,
                    ..
                })
            } if *operation == op
        )));
    }

    #[test]
    fn drain_retain_and_handoff_rehome_when_last_attempt_finishes() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();

        let small = FleetName::try_new("small").expect("small");
        let i_busy = InstanceId::try_new("i-busy").expect("i-busy");
        let i_idle = InstanceId::try_new("i-idle").expect("i-idle");

        let w_busy = sched
            .register(
                now(1),
                worker_reg("small", "i-busy", 1, 16_000, 16, 100),
                &mut out,
            )
            .expect("w_busy");
        let w_idle = sched
            .register(
                now(1),
                worker_reg("small", "i-idle", 2, 16_000, 16, 100),
                &mut out,
            )
            .expect("w_idle");

        // Drain i-idle before handoff and verify retain_drains keeps it before grace and prunes
        // past grace.
        sched
            .set_draining(now(2), &small, &i_idle, true, &mut out)
            .expect("drain i-idle");
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::SetWorkerDraining {
                worker,
                draining: true
            } if *worker == w_idle
        )));
        let empty_census = Census::default();
        retain(&mut sched, 3, 10, &empty_census);
        assert!(sched.cordons().contains(0, &i_idle));
        retain(&mut sched, 13, 10, &empty_census);
        assert!(!sched.cordons().contains(0, &i_idle));

        // Keep w_idle drained so the submitted op lands deterministically on w_busy.
        sched
            .set_draining(now(14), &small, &i_idle, true, &mut out)
            .expect("drain i-idle");
        out.clear();
        sched
            .execute(now(15), exec_req("operations/run", b"run", 100), &mut out)
            .expect("execute");
        let (assigned, _, att, _) = extract_assign(&out).expect("assigned");
        assert_eq!(assigned, w_busy);

        // Start handoff -> freezes dispatch, drains workers, immediately rehomes w_idle.
        out.clear();
        let mut drain = ControllerDrain::default();
        sched
            .hand_off(now(16), true, &mut drain, &mut out)
            .expect("handoff");
        assert!(!drain.complete);
        assert_eq!(drain.workers.len(), 1);
        assert_eq!(drain.workers[0].instance, i_busy);
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::RehomeWorker { worker, reason: RehomeReason::Idle } if *worker == w_idle
        )));
        assert!(
            !out.iter()
                .any(|e| matches!(e, Effect::RehomeWorker { worker, .. } if *worker == w_busy))
        );
        assert!(matches!(
            sched.execute(now(17), exec_req("operations/new", b"new", 100), &mut out),
            Err(ExecuteError::HandingOff)
        ));

        // Executed keeps disk on w_busy -> NOT rehomed until Completed finishes.
        out.clear();
        sched.on_worker(
            now(18),
            w_busy,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: att.clone(),
                usage: AttemptUsage::default(),
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        assert!(
            !out.iter()
                .any(|e| matches!(e, Effect::RehomeWorker { worker, .. } if *worker == w_busy))
        );

        out.clear();
        sched.on_worker(
            now(19),
            w_busy,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id: att,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            &mut out,
        );
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::RehomeWorker { worker, reason: RehomeReason::Idle } if *worker == w_busy
        )));
    }

    #[test]
    fn timers_handle_ack_timeout_worker_timeout_and_client_less_expiry() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut policy = default_policy();
        policy.dispatch_ack_timeout = Duration::from_secs(5);
        policy.worker_timeout = Duration::from_secs(10);
        policy.client_action_timeout = Duration::from_secs(15);
        let mut sched = make_scheduler(&cat, policy);
        let mut out = Effects::new();

        let w = sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 16, 100),
                &mut out,
            )
            .expect("register");
        assert_eq!(sched.next_deadline(), Some(now(11).tick));

        let op = sched
            .execute(now(2), exec_req("operations/ack", b"ack", 100), &mut out)
            .expect("execute");
        let (_, _, att, _) = extract_assign(&out).expect("assign");
        assert_eq!(sched.next_deadline(), Some(now(7).tick));

        // Ack timeout fires at t=7s -> kills attempt & requeues onto w.
        out.clear();
        sched.on_timer(now(7), &mut out);
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::KillWorker {
                reason: KillReason::AckTimeout,
                ..
            }
        )));
        let (_, _, att2, _) = extract_assign(&out).expect("re-assigned");
        assert_ne!(att, att2);

        // Worker accepts att2 at t=8s, then client unwatches at t=9s.
        out.clear();
        sched.on_worker(
            now(8),
            w,
            WorkerEvent::Accept { attempt_id: att2 },
            &mut out,
        );
        sched.unwatch(now(9), op, Some(build()), &mut out);

        // Worker goes silent past t=18s -> worker_timeout closes worker & requeues op.
        out.clear();
        sched.on_timer(now(18), &mut out);
        assert!(
            out.iter()
                .any(|e| matches!(e, Effect::CloseWorker { worker } if *worker == w))
        );
        assert_eq!(
            sched.operations().get(op).expect("op").stage,
            OperationStage::Queued
        );

        // Client-less timeout expires queued op at t=24s (9s + 15s).
        out.clear();
        sched.on_timer(now(24), &mut out);
        assert!(sched.operations().get(op).is_none());
        assert!(sched.queue().is_empty());
    }

    /// Scheduler with empty learned history, as after a sampler-generation bump, using the
    /// shipped cold-start defaults and one large worker.
    fn cold_history_scheduler() -> (Scheduler, WorkerKey) {
        let catalog =
            FleetCatalog::try_new(vec![fleet_props("small", 512, None)]).expect("catalog");
        let policy = SchedulerPolicy {
            expected_gang_version: "0.3.9".to_owned(),
            ..SchedulerPolicy::default()
        };
        let mut sched = make_scheduler(&catalog, policy);
        let mut reg = worker_reg("small", "i-cold", 1, 8_000, 512, 4_000);
        reg.ceilings.cpu_millicores = 8_000;
        let worker = sched
            .register(now(1), reg, &mut Effects::new())
            .expect("worker");
        (sched, worker)
    }

    /// 3000m lifetime average with 20% headroom. The 3000m bucket midpoint (3083m) exceeds the
    /// exact maximum, so the exact-max cap makes the result exact.
    const COLD_LEARNED_MILLICORES: u64 = 3_600;

    /// Runs one attempt of `request` to completion with a 3000m lifetime average, returning the
    /// CPU reserved for it.
    fn run_cold_attempt(
        sched: &mut Scheduler,
        worker: WorkerKey,
        request: AdmissionRequest,
        at: u64,
    ) -> u64 {
        let usage = AttemptUsage {
            cpu_time: Some(Duration::from_secs(30)),
            wall_time: Duration::from_secs(10),
            cpu_pressure: None,
            io_pressure: None,
            cpu_starved: false,
            peak_memory: Some(Bytes::gib(1)),
            peak_disk: Some(Bytes::gib(1)),
            oom_kills: 0,
        };
        run_cold_attempt_with(sched, worker, request, at, usage)
    }

    /// Runs one attempt of `request` to completion reporting `usage`, returning the CPU reserved
    /// for it.
    fn run_cold_attempt_with(
        sched: &mut Scheduler,
        worker: WorkerKey,
        request: AdmissionRequest,
        at: u64,
        usage: AttemptUsage,
    ) -> u64 {
        let mut out = Effects::new();
        sched.execute(now(at), request, &mut out).expect("execute");
        let (_, attempt, attempt_id, _) = extract_assign(&out).expect("assigned");
        let reserved = sched
            .attempts()
            .get(attempt)
            .expect("attempt")
            .reservation
            .cpu_millicores;
        sched.on_worker(
            now(at + 1),
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            &mut out,
        );
        sched.on_worker(
            now(at + 2),
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt_id.clone(),
                usage,
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            }),
            &mut out,
        );
        sched.on_worker(
            now(at + 3),
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: Some((now(at + 1).wall, now(at + 2).wall)),
            }),
            &mut out,
        );
        reserved
    }

    #[test]
    fn cold_history_converges_after_one_completed_attempt_for_a_named_target() {
        let (mut sched, worker) = cold_history_scheduler();
        let mut reserved = Vec::new();
        for attempt in 0..4_u64 {
            let name = format!("operations/named-{attempt}");
            let request = exec_req(&name, name.as_bytes(), 100);
            reserved.push(run_cold_attempt(
                &mut sched,
                worker,
                request,
                10 + attempt * 10,
            ));
        }
        assert_eq!(
            reserved[0], 250,
            "no history and no floor reserves cold_start"
        );
        for later in &reserved[1..] {
            assert_eq!(
                *later, COLD_LEARNED_MILLICORES,
                "learned from one completed attempt: {reserved:?}"
            );
        }
    }

    /// Production evidence: `//bazel/check:workspace_source_test` runs 6-10 s with a one-second
    /// 15-core start burst and carried a learned reservation of 13,984m on a 15-core worker.
    #[test]
    fn short_attempt_with_a_start_burst_learns_its_whole_run_average() {
        // 13 s of CPU over 8 s of wall time is a 1625m whole-run average. It falls in the
        // [1414, 1681) bucket, whose geometric midpoint is 1541m (below the 1625m exact maximum,
        // so uncapped); with 20% headroom (rounded up) the learned reservation is exactly 1850m.
        // Main learned the bucket upper edge (1681m) capped by the 1625m maximum, so 1950m with
        // headroom; this scenario's value differs from that and so discriminates the midpoint.
        const EXPECTED_MILLICORES: u64 = 1_850;
        // Learned CPU comes solely from the lifetime average (`cpu_time / wall_time`).
        let (mut sched, worker) = cold_history_scheduler();
        let reserved: Vec<u64> = (0..5_u64)
            .map(|attempt| {
                let mut request = exec_req(
                    &format!("operations/workspace-source-{attempt}"),
                    format!("workspace-source-{attempt}").as_bytes(),
                    100,
                );
                request.target = Some(
                    TargetLabel::try_new("//bazel/check:workspace_source_test").expect("target"),
                );
                request.mnemonic = Some(Mnemonic::try_new("TestRunner").expect("mnemonic"));
                let usage = AttemptUsage {
                    cpu_time: Some(Duration::from_secs(13)),
                    wall_time: Duration::from_secs(8),
                    cpu_pressure: None,
                    io_pressure: None,
                    cpu_starved: false,
                    peak_memory: Some(Bytes::gib(1)),
                    peak_disk: Some(Bytes::gib(1)),
                    oom_kills: 0,
                };
                run_cold_attempt_with(&mut sched, worker, request, 10 + attempt * 10, usage)
            })
            .collect();
        for later in &reserved[1..] {
            assert_eq!(
                *later, EXPECTED_MILLICORES,
                "learned reservation: {reserved:?}"
            );
        }
    }

    #[test]
    fn cold_history_keeps_the_client_floor_until_learned() {
        let (mut sched, worker) = cold_history_scheduler();
        let mut request = exec_req("operations/floored", b"floored", 100);
        request
            .platform_properties
            .insert(property::CPU_MILLICORES.to_owned(), "1000".to_owned());
        assert_eq!(run_cold_attempt(&mut sched, worker, request, 10), 1_000);
    }

    #[test]
    fn cold_command_digest_converges_after_the_second_completed_attempt() {
        let (mut sched, worker) = cold_history_scheduler();
        let reserved: Vec<u64> = (0..4_u64)
            .map(|attempt| {
                let name = format!("operations/command-{attempt}");
                let mut request = exec_req(&name, name.as_bytes(), 100);
                request.target = None;
                request.mnemonic = None;
                request.command_digest = "shared-command".to_owned();
                run_cold_attempt(&mut sched, worker, request, 10 + attempt * 10)
            })
            .collect();
        assert_eq!(
            &reserved[..2],
            &[250, 250],
            "command probation keeps the key cold through its first completion: {reserved:?}"
        );
        for later in &reserved[2..] {
            assert_eq!(
                *later, COLD_LEARNED_MILLICORES,
                "learned after the second completed attempt: {reserved:?}"
            );
        }
    }

    #[test]
    fn cold_actions_without_floors_are_reclaimed_beyond_their_reservations() {
        let (mut sched, worker) = cold_history_scheduler();
        let mut out = Effects::new();
        let submit = |sched: &mut Scheduler, out: &mut Effects, first: usize, last: usize| {
            for index in first..last {
                let name = format!("operations/cold-{index}");
                let key = sched
                    .execute(now(2), exec_req(&name, name.as_bytes(), 100), out)
                    .expect("execute");
                assert_eq!(
                    sched.operations().get(key).expect("operation").stage,
                    OperationStage::Running,
                    "cold action {index} must dispatch"
                );
            }
        };
        submit(&mut sched, &mut out, 0, 20);
        // The worker measures every cold attempt at 50 millicores.
        let measured: Vec<crate::workers::AttemptCpuReport> = out
            .iter()
            .filter_map(|effect| match effect {
                Effect::AssignWorker { attempt_id, .. } => Some(crate::workers::AttemptCpuReport {
                    attempt_id: attempt_id.clone(),
                    millicores: 50,
                    starved: false,
                }),
                _ => None,
            })
            .collect();
        assert_eq!(measured.len(), 20);
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                inflight: Vec::new(),
                load: Some(crate::workers::WorkerLoadSnapshot {
                    non_guaranteed_observed_cpu_millicores: 1_000,
                    observed_cpu_millicores: 1_000,
                    cpu_psi_percent: 0,
                    cpu_saturated: false,
                    reclaimable_cpu_millicores: 5_800,
                    sample_seq: 1,
                    unattributed_cpu_millicores: 0,
                    higher_tier_cpu: None,
                }),
                attempt_cpu: Some(measured),
            },
            &mut out,
        );
        submit(&mut sched, &mut out, 20, 40);
        let worker = sched.workers().get(worker).expect("worker");
        assert_eq!(worker.inflight_attempts, 40);
        assert_eq!(worker.guaranteed_cpu_millicores(), 0);
        assert!(
            worker.ledger.reserved().cpu_millicores > worker.ledger.capacity().cpu_millicores,
            "reservations {} must exceed the {} physical millicores",
            worker.ledger.reserved().cpu_millicores,
            worker.ledger.capacity().cpu_millicores
        );
    }

    #[test]
    fn cold_actions_on_a_worker_that_does_not_list_its_attempts_are_charged_their_reservations() {
        let (mut sched, worker) = cold_history_scheduler();
        let mut out = Effects::new();
        let running = |sched: &Scheduler| {
            sched
                .workers()
                .get(worker)
                .expect("worker")
                .inflight_attempts
        };
        for index in 0..20 {
            let name = format!("operations/cold-{index}");
            sched
                .execute(now(2), exec_req(&name, name.as_bytes(), 100), &mut out)
                .expect("execute");
        }
        assert_eq!(running(&sched), 20);
        // The pool reads 1,000 millicores, but without the list nothing says what the attempts use:
        // each counts what it is expected to use, which for an action without history is its whole
        // reservation, so the worker takes no more than its reservations allow.
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                inflight: Vec::new(),
                load: Some(crate::workers::WorkerLoadSnapshot {
                    non_guaranteed_observed_cpu_millicores: 1_000,
                    observed_cpu_millicores: 1_000,
                    cpu_psi_percent: 0,
                    cpu_saturated: false,
                    reclaimable_cpu_millicores: 5_800,
                    sample_seq: 1,
                    unattributed_cpu_millicores: 0,
                    higher_tier_cpu: None,
                }),
                attempt_cpu: None,
            },
            &mut out,
        );
        for index in 20..40 {
            let name = format!("operations/cold-{index}");
            sched
                .execute(now(4), exec_req(&name, name.as_bytes(), 100), &mut out)
                .expect("execute");
        }
        assert_eq!(
            running(&sched),
            32,
            "unlisted cold attempts count their whole reservations: 5,000 of 8,000 leaves twelve more without subtracting headroom from base_free"
        );
    }

    /// The queue waits an effect batch ended, with how each ended.
    fn queue_waits(out: &Effects) -> Vec<(OperationKey, Duration, gang_spi::QueueEnd)> {
        out.iter()
            .filter_map(|effect| match effect {
                Effect::QueueWaitEnded {
                    operation,
                    elapsed,
                    end,
                    ..
                } => Some((*operation, *elapsed, *end)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_dispatch_ends_the_wait_that_began_at_its_queue_entry() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let op = sched
            .execute(
                now(2),
                exec_req("operations/waits", b"waits", 100),
                &mut out,
            )
            .expect("execute");
        assert!(queue_waits(&out).is_empty(), "still queued");

        out.clear();
        sched
            .register(
                now(9),
                worker_reg("small", "i-1", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("worker");

        assert_eq!(
            queue_waits(&out),
            [(op, Duration::from_secs(7), gang_spi::QueueEnd::Dispatched)],
            "the wait ends in the scan that assigns it, whatever happens to the attempt later"
        );
        assert!(
            out.iter()
                .any(|effect| matches!(effect, Effect::QueueWaitEnded { fleet: Some(0), .. })),
            "a dispatch names the fleet of its worker"
        );
    }

    #[test]
    fn cancelling_a_queued_operation_ends_its_wait_at_the_cancel() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let op = sched
            .execute(
                now(2),
                exec_req("operations/waits", b"waits", 100),
                &mut out,
            )
            .expect("execute");

        out.clear();
        sched.cancel(now(12), op, &mut out);

        assert_eq!(
            queue_waits(&out),
            [(op, Duration::from_secs(10), gang_spi::QueueEnd::Cancelled)],
            "exactly the time from the queue entry to the cancel"
        );
    }

    #[test]
    fn cancelling_a_running_operation_ends_no_queue_wait() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("worker");
        let op = sched
            .execute(now(2), exec_req("operations/runs", b"runs", 100), &mut out)
            .expect("execute");
        assert!(extract_assign(&out).is_some(), "a worker took it");

        out.clear();
        sched.cancel(now(12), op, &mut out);

        assert!(
            queue_waits(&out).is_empty(),
            "its wait ended when the worker took it"
        );
    }

    #[test]
    fn cancelling_after_a_requeue_ends_the_wait_that_began_at_the_requeue() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let worker = sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("worker");
        let op = sched
            .execute(
                now(2),
                exec_req("operations/requeued", b"requeued", 100),
                &mut out,
            )
            .expect("execute");
        assert!(extract_assign(&out).is_some(), "a worker took it");
        sched.on_worker_lost(now(30), worker, &mut out);
        assert_eq!(
            sched.operations().get(op).expect("op").stage,
            OperationStage::Queued
        );

        out.clear();
        sched.cancel(now(37), op, &mut out);

        assert_eq!(
            queue_waits(&out),
            [(op, Duration::from_secs(7), gang_spi::QueueEnd::Cancelled)],
            "not the 35 seconds since admission"
        );
    }

    #[test]
    fn dropping_a_queued_operation_nobody_waits_for_ends_its_wait() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut policy = default_policy();
        policy.client_action_timeout = Duration::from_secs(5);
        let mut sched = make_scheduler(&cat, policy);
        let mut out = Effects::new();
        let op = sched
            .execute(
                now(2),
                exec_req("operations/dropped", b"dropped", 100),
                &mut out,
            )
            .expect("execute");
        sched.unwatch(now(3), op, Some(build()), &mut out);

        out.clear();
        sched.on_timer(now(8), &mut out);

        assert_eq!(
            queue_waits(&out),
            [(op, Duration::from_secs(6), gang_spi::QueueEnd::Dropped)],
            "the wait counts although the operation is dropped from the registry"
        );
        assert!(sched.operations().get(op).is_none());
    }

    fn requeue_causes(out: &Effects) -> Vec<(OperationKey, RequeueCause)> {
        out.iter()
            .filter_map(|effect| match effect {
                Effect::Requeued { operation, cause } => Some((*operation, *cause)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_retryable_worker_failure_requeues_with_its_cause_and_the_same_reservation() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let worker = sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("worker");
        let op = sched
            .execute(
                now(2),
                exec_req("operations/retry", b"retry", 100),
                &mut out,
            )
            .expect("execute");
        let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        let reservation = sched.operations().get(op).expect("op").reservation;

        out.clear();
        sched.on_worker(
            now(3),
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Failed(WorkerFailure {
                    code: WorkerFailureCode::Retryable(13),
                    message: "execution failed".to_owned(),
                    details: Vec::new(),
                }),
                execution_timestamps: None,
            }),
            &mut out,
        );

        assert_eq!(requeue_causes(&out)[0], (op, RequeueCause::Retry));
        assert_eq!(
            sched.operations().get(op).expect("op").reservation,
            reservation
        );
    }

    fn cancelled_causes(out: &Effects) -> Vec<(OperationKey, CancelCause)> {
        out.iter()
            .filter_map(|effect| match effect {
                Effect::NotifyWatchers {
                    operation,
                    event: OperationUpdate::Cancelled(cause),
                } => Some((*operation, *cause)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_cancel_names_who_cancelled() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let op = sched
            .execute(now(2), exec_req("operations/c", b"c", 100), &mut out)
            .expect("execute");

        out.clear();
        sched.cancel(now(3), op, &mut out);
        assert_eq!(cancelled_causes(&out), [(op, CancelCause::Client)]);

        out.clear();
        sched.cancel(now(4), op, &mut out);
        assert!(
            cancelled_causes(&out).is_empty(),
            "an operation that already ended is not cancelled again"
        );
    }

    #[test]
    fn a_client_less_expiry_names_its_cause_for_a_queued_and_for_a_running_operation() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut policy = default_policy();
        policy.client_action_timeout = Duration::from_secs(5);
        let mut sched = make_scheduler(&cat, policy);
        let mut out = Effects::new();
        sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 4_000, 8, 100),
                &mut out,
            )
            .expect("worker");
        let running = sched
            .execute(now(2), exec_req("operations/r", b"r", 100), &mut out)
            .expect("running");
        let queued = sched
            .execute(now(2), exec_req("operations/q", b"q", 100), &mut out)
            .expect("queued");
        assert!(extract_assign(&out).is_some());
        out.clear();
        sched.unwatch(now(3), running, Some(build()), &mut out);
        sched.unwatch(now(3), queued, Some(build()), &mut out);
        let armed: Vec<_> = out
            .iter()
            .filter_map(|effect| match effect {
                Effect::ClientLessArmed { operation, timeout } => Some((*operation, *timeout)),
                _ => None,
            })
            .collect();
        assert_eq!(
            armed,
            [
                (running, Duration::from_secs(5)),
                (queued, Duration::from_secs(5))
            ],
            "the timer is armed once per operation that lost its last watcher"
        );

        out.clear();
        sched.on_timer(now(9), &mut out);

        let mut causes = cancelled_causes(&out);
        causes.sort_by_key(|(operation, _)| *operation == queued);
        assert_eq!(
            causes,
            [
                (running, CancelCause::ClientLessExpiry),
                (queued, CancelCause::ClientLessExpiry)
            ]
        );
    }

    #[test]
    fn a_requeue_says_why_the_operation_returned_to_the_queue_before_it_is_queued() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        let worker = sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("worker");
        let op = sched
            .execute(now(2), exec_req("operations/lost", b"lost", 100), &mut out)
            .expect("execute");
        assert!(
            !out.iter()
                .any(|effect| matches!(effect, Effect::Requeued { .. })),
            "the first queue entry is an admission, not a requeue"
        );

        out.clear();
        sched.on_worker_lost(now(3), worker, &mut out);

        let events: Vec<_> = out
            .iter()
            .filter_map(|effect| match effect {
                Effect::Requeued { operation, cause } => {
                    Some(format!("requeued {operation:?} {cause:?}"))
                }
                Effect::NotifyWatchers {
                    operation,
                    event: OperationUpdate::Queued,
                } => Some(format!("queued {operation:?}")),
                _ => None,
            })
            .collect();
        assert_eq!(
            events,
            [
                format!("requeued {op:?} WorkerLoss"),
                format!("queued {op:?}")
            ]
        );
    }

    /// An action that asks for the given memory and, when set, disk.
    fn sized_request(name: &str, memory_gib: u64, disk_gib: Option<u64>) -> AdmissionRequest {
        let mut request = exec_req(&format!("operations/{name}"), name.as_bytes(), 100);
        request.platform_properties.insert(
            property::MEMORY_KB.to_owned(),
            (memory_gib * 1024 * 1024).to_string(),
        );
        if let Some(disk) = disk_gib {
            request.platform_properties.insert(
                property::DISK_KB.to_owned(),
                (disk * 1024 * 1024).to_string(),
            );
        }
        request
    }

    /// A 2 GiB worker of the small fleet: no action of 6 GiB fits it.
    fn register_spare(sched: &mut Scheduler, seed: u8, at: u64, out: &mut Effects) -> WorkerKey {
        sched
            .register(
                now(at),
                worker_reg("small", &format!("i-spare-{seed}"), seed, 4_000, 2, 100),
                out,
            )
            .expect("spare worker")
    }

    fn pending_for(out: &Effects, operation: OperationKey) -> Vec<&'static str> {
        out.iter()
            .filter_map(|effect| match effect {
                Effect::PendingReason {
                    operation: pending,
                    reason,
                    ..
                } if *pending == operation => Some(*reason),
                _ => None,
            })
            .collect()
    }

    /// Registers and loses a spare worker: a scan of that worker, then a pass over every fleet.
    fn scan_and_pass(sched: &mut Scheduler, seed: u8, at: u64, out: &mut Effects) {
        let spare = register_spare(sched, seed, at, out);
        sched.on_worker_lost(now(at), spare, out);
    }

    struct BlockedInTwoFleets {
        sched: Scheduler,
        large: WorkerKey,
        running_on_large: AttemptId,
        blocked: OperationKey,
        out: Effects,
    }

    /// A small fleet whose worker lacks memory for `blocked`, and a large fleet whose worker
    /// lacks disk for it: the reasons differ by fleet, and a pass over both says `disk`.
    fn blocked_in_two_fleets() -> BlockedInTwoFleets {
        let cat = two_fleet_catalog();
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        sched
            .register(
                now(1),
                worker_reg("small", "i-small", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("small worker");
        let large = sched
            .register(
                now(1),
                worker_reg("large", "i-large", 2, 16_000, 32, 100),
                &mut out,
            )
            .expect("large worker");
        sched
            .execute(
                now(2),
                sized_request("fills-small-memory", 6, None),
                &mut out,
            )
            .expect("small runner");
        out.clear();
        sched
            .execute(
                now(2),
                sized_request("fills-large-disk", 20, Some(95)),
                &mut out,
            )
            .expect("large runner");
        let (worker, _, running_on_large, _) = extract_assign(&out).expect("assigned");
        assert_eq!(worker, large, "only the large fleet has 20 GiB");
        out.clear();
        let blocked = sched
            .execute(now(3), sized_request("blocked", 6, None), &mut out)
            .expect("blocked");
        BlockedInTwoFleets {
            sched,
            large,
            running_on_large,
            blocked,
            out,
        }
    }

    #[test]
    fn an_operation_waiting_for_a_held_worker_names_the_holder() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("worker");
        sched
            .execute(now(2), sized_request("running", 6, None), &mut out)
            .expect("running");
        let mut gate = sized_request("gate", 8, None);
        gate.priority = 250;
        let holder = sched.execute(now(3), gate, &mut out).expect("gate");
        out.clear();

        let waiting = sched
            .execute(now(4), sized_request("small-one", 1, None), &mut out)
            .expect("waiting");

        let reasons: Vec<_> = out
            .iter()
            .filter_map(|effect| match effect {
                Effect::PendingReason {
                    operation,
                    reason,
                    holder,
                } if *operation == waiting => Some((*reason, *holder)),
                _ => None,
            })
            .collect();
        assert_eq!(
            reasons,
            [("held_by", Some(holder))],
            "the gate action holds the only worker"
        );
    }

    #[test]
    fn an_operation_blocked_differently_in_two_fleets_reports_its_reason_once_across_passes() {
        let BlockedInTwoFleets {
            mut sched,
            blocked,
            mut out,
            ..
        } = blocked_in_two_fleets();
        let mut reported = pending_for(&out, blocked);
        assert_eq!(reported, ["disk"], "the whole evaluation says why");

        for (index, seed) in (10_u8..14).enumerate() {
            out.clear();
            scan_and_pass(&mut sched, seed, 4 + index as u64, &mut out);
            reported.extend(pending_for(&out, blocked));
        }

        assert_eq!(
            reported,
            ["disk"],
            "a pass sees the small fleet alone first, and says nothing about it"
        );
        let op = sched.operations().get(blocked).expect("blocked");
        assert_eq!(sched.queue().pending_reason(op), Some("disk"));
    }

    #[test]
    fn worker_scans_alternating_with_fleet_passes_report_one_reason() {
        let cat = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&cat, default_policy());
        let mut out = Effects::new();
        for seed in 1..=2_u8 {
            sched
                .register(
                    now(1),
                    worker_reg("small", &format!("i-{seed}"), seed, 16_000, 8, 100),
                    &mut out,
                )
                .expect("worker");
        }
        // One worker lacks memory for the blocked action, the other lacks disk.
        sched
            .execute(now(2), sized_request("fills-memory", 6, None), &mut out)
            .expect("runner");
        sched
            .execute(now(2), sized_request("fills-disk", 1, Some(95)), &mut out)
            .expect("runner");
        out.clear();
        let blocked = sched
            .execute(now(3), sized_request("blocked", 6, None), &mut out)
            .expect("blocked");
        let mut reported = pending_for(&out, blocked);
        assert_eq!(reported, ["disk"]);

        for (index, seed) in (10_u8..14).enumerate() {
            out.clear();
            scan_and_pass(&mut sched, seed, 4 + index as u64, &mut out);
            reported.extend(pending_for(&out, blocked));
        }

        assert_eq!(
            reported,
            ["disk"],
            "the spare's scan says memory and the pass says disk, but only the pass counts"
        );
    }

    /// How many queued operations the pending cells count, whatever their reason.
    fn counted_pending(sched: &Scheduler) -> u64 {
        sched
            .queue()
            .pending_cells()
            .map(|(_, _, count, _)| count)
            .sum()
    }

    #[test]
    fn a_refit_that_clears_the_reason_evaluates_the_operation_again_beyond_the_scan_limit() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 16, None)]).expect("catalog");
        let mut policy = default_policy();
        // The rescan of the fleet stops after one blocked entry in each of its two segments, so
        // it never reaches the operations behind the first two.
        policy.dispatch_scan_limit = 1;
        let mut sched = make_scheduler(&catalog, policy);
        let mut out = Effects::new();
        let mut reg = worker_reg("small", "i-live", 1, 8_000, 16, 100);
        reg.ceilings.cpu_millicores = 8_000;
        reg.max_inflight = NonZeroU32::new(1);
        let worker = sched.register(now(1), reg, &mut out).expect("worker");
        sched
            .execute(
                now(2),
                exec_req("operations/first", b"first", 100),
                &mut out,
            )
            .expect("first");
        let (_, _, attempt_id, _) = extract_assign(&out).expect("assigned");
        sched.on_worker(
            now(2),
            worker,
            WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            &mut out,
        );
        let queued: Vec<OperationKey> = (0..4)
            .map(|index| {
                sched
                    .execute(
                        now(3),
                        exec_req(
                            &format!("operations/queued-{index}"),
                            format!("queued-{index}").as_bytes(),
                            100,
                        ),
                        &mut out,
                    )
                    .expect("queued")
            })
            .collect();
        let before: Vec<ActionResources> = queued
            .iter()
            .map(|&key| {
                let waiting = sched.operations().get(key).expect("queued");
                assert!(
                    sched.queue().pending_reason(waiting).is_some(),
                    "the admission evaluated it"
                );
                waiting.reservation
            })
            .collect();
        out.clear();

        sched.on_worker(
            now(4),
            worker,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                load: None,
                inflight: vec![crate::attempts::AttemptUsageUpdate {
                    attempt_id,
                    cpu_millicores: 6_000,
                    memory: Bytes::gib(6),
                }],
                attempt_cpu: None,
            },
            &mut out,
        );
        for (&key, before) in queued.iter().zip(&before) {
            let refitted = sched.operations().get(key).expect("queued");
            assert_ne!(
                refitted.reservation, *before,
                "the observation refit {key:?}"
            );
            assert!(
                sched.queue().pending_reason(refitted).is_some(),
                "{key:?} was refitted and must be evaluated again, whatever the scan reached"
            );
        }

        // Only worker scans follow: they record nothing, and the reason must stay.
        scan_and_pass(&mut sched, 9, 5, &mut out);
        for &key in &queued {
            let waiting = sched.operations().get(key).expect("queued");
            assert!(
                sched.queue().pending_reason(waiting).is_some(),
                "a worker registering does not take the reason away"
            );
        }
        assert_eq!(
            counted_pending(&sched),
            4,
            "the gauges still count every operation"
        );
    }

    #[test]
    fn a_promotion_evaluates_the_operation_again_and_records_why_it_waits() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("small", 8, None)]).expect("catalog");
        let mut sched = make_scheduler(&catalog, default_policy());
        let mut out = Effects::new();
        sched
            .register(
                now(1),
                worker_reg("small", "i-1", 1, 16_000, 8, 100),
                &mut out,
            )
            .expect("worker");
        sched
            .execute(now(2), sized_request("running", 6, None), &mut out)
            .expect("running");
        let blocked = sched
            .execute(now(3), sized_request("blocked", 6, None), &mut out)
            .expect("blocked");
        assert_eq!(
            sched.operations().get(blocked).expect("blocked").stage,
            OperationStage::Queued,
            "the worker has no room for a second 6 GiB action"
        );
        out.clear();

        let mut promotion = sized_request("blocked", 6, None);
        promotion.name = OperationName::try_new("operations/promoted").expect("name");
        promotion.priority = 200;
        let joined = sched.execute(now(4), promotion, &mut out).expect("joined");
        assert_eq!(
            joined, blocked,
            "the second Execute joins the queued action"
        );

        let op = sched.operations().get(blocked).expect("blocked");
        assert_eq!(op.priority, 200, "the Execute promoted the action");
        assert_eq!(op.stage, OperationStage::Queued);
        assert!(
            sched.queue().pending_reason(op).is_some(),
            "the promotion evaluated the action again instead of clearing its reason"
        );
        assert_eq!(counted_pending(&sched), 1);
    }

    #[test]
    fn a_reason_found_in_an_earlier_fleet_is_not_reported_after_a_later_fleet_places_the_operation()
    {
        let BlockedInTwoFleets {
            mut sched,
            large,
            running_on_large,
            blocked,
            ..
        } = blocked_in_two_fleets();

        // The large fleet's runner finishes: the pass scans the small fleet first, where the
        // operation is still blocked, then places it in the large fleet.
        let out = finish_attempt_ok(&mut sched, large, running_on_large, 4, 5);

        let placed = out.iter().any(|effect| {
            matches!(effect, Effect::AssignWorker { operation, .. } if *operation == blocked)
        });
        assert!(placed, "the large fleet has room now");
        assert!(
            pending_for(&out, blocked).is_empty(),
            "no reason may follow, or precede, a placement in the same pass: {:?}",
            pending_for(&out, blocked)
        );
    }
}
