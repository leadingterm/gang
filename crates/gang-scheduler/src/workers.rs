//! Slab-indexed worker registry, physical instance generation tracking, and `WorkerId` minting.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZeroU32;
use std::sync::Arc;

use gang_spi::WorkerCacheStats;
use gang_types::ActionEnvironment;
use gang_types::ActionResources;
use gang_types::AttemptId;
use gang_types::AttemptIdError;
use gang_types::Bytes;
use gang_types::FleetCatalog;
use gang_types::FleetCountError;
use gang_types::FleetName;
use gang_types::FleetSet;
use gang_types::InstanceId;
use gang_types::InstanceType;
use gang_types::MAX_FLEETS;
use gang_types::NameError;
use gang_types::WorkerId;
use gang_types::property;
use thiserror::Error;

use crate::ledger::{LedgerError, WorkerLedger};
use crate::operations::{Now, Slab};
use crate::qos::PriorityTier;

/// Generation-checked `u32` handle for a registered worker in [`WorkerRegistry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkerKey {
    index: u32,
    generation: u32,
}

impl WorkerKey {
    /// Returns the slab slot index.
    #[must_use]
    pub const fn index(self) -> u32 {
        self.index
    }

    /// Returns the slot generation counter.
    #[must_use]
    pub const fn generation(self) -> u32 {
        self.generation
    }
}

/// Compact bitset of drain, cordon, controller-handoff, and pause sources on a [`Worker`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DrainSources(u8);

impl DrainSources {
    const GOING_AWAY: u8 = 1 << 0;
    const INSTANCE: u8 = 1 << 1;
    const CORDON: u8 = 1 << 2;
    const CONTROLLER: u8 = 1 << 3;
    const PAUSED: u8 = 1 << 4;
    pub(crate) const STANDBY: u8 = 1 << 5;
    const PROVIDER_ABSENT: u8 = 1 << 6;

    /// Returns `true` when any drain source (`going_away`, `instance`, or `controller`) is active.
    #[must_use]
    pub const fn is_draining(self) -> bool {
        (self.0 & (Self::GOING_AWAY | Self::INSTANCE | Self::CONTROLLER)) != 0
    }

    /// Returns `true` when the worker is being retired for good: its instance drains or is
    /// cordoned, it said goodbye, or the provider no longer has it. A fault or a keepalive
    /// timeout is none of these.
    #[must_use]
    pub const fn is_retiring(self) -> bool {
        (self.0 & (Self::GOING_AWAY | Self::INSTANCE | Self::CORDON | Self::PROVIDER_ABSENT)) != 0
    }

    /// Returns `true` when the worker's physical instance is cordoned.
    #[must_use]
    pub const fn is_cordoned(self) -> bool {
        (self.0 & Self::CORDON) != 0
    }

    /// Returns `true` when the worker is paused.
    #[must_use]
    pub const fn is_paused(self) -> bool {
        (self.0 & Self::PAUSED) != 0
    }

    /// Whether the controller is holding this worker outside the fleet's dispatch limit.
    #[must_use]
    pub const fn is_standby(self) -> bool {
        (self.0 & Self::STANDBY) != 0
    }

    pub(crate) fn can_take_slot(self) -> bool {
        !self.is_draining() && !self.is_cordoned() && !self.is_provider_absent()
    }

    pub(crate) const fn is_provider_absent(self) -> bool {
        self.0 & Self::PROVIDER_ABSENT != 0
    }

    /// Returns `true` when the worker sent `GoingAway`.
    #[must_use]
    pub const fn is_going_away(self) -> bool {
        (self.0 & Self::GOING_AWAY) != 0
    }

    /// Returns `true` when any drain, cordon, or pause flag blocks assignment.
    #[must_use]
    pub const fn blocks_assignment(self) -> bool {
        self.0 != 0
    }

    pub(crate) const fn set(&mut self, bit: u8, active: bool) {
        if active {
            self.0 |= bit;
        } else {
            self.0 &= !bit;
        }
    }
}

/// Lifecycle flags on a [`Worker`] generation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct WorkerFlags(u8);

impl WorkerFlags {
    const CURRENT_BUILD: u8 = 1 << 0;
    const SINGLE_USE: u8 = 1 << 1;
    const SINGLE_USE_EXHAUSTED: u8 = 1 << 2;
    const DISK_HOLD: u8 = 1 << 3;

    const fn get(self, bit: u8) -> bool {
        (self.0 & bit) != 0
    }

    const fn set(&mut self, bit: u8, value: bool) {
        if value {
            self.0 |= bit;
        } else {
            self.0 &= !bit;
        }
    }
}

/// Errors returned when minting a random [`WorkerId`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WorkerIdError {
    /// Reading OS randomness failed.
    #[error(transparent)]
    Entropy(#[from] AttemptIdError),
    /// The resulting worker identifier failed validation.
    #[error(transparent)]
    Name(#[from] NameError),
}

/// Mints a deterministic [`WorkerId`] formatted as `{instance}-{uuid}` via
/// [`InstanceId::worker_name`].
///
/// # Errors
///
/// Returns [`NameError`] if the combined identifier is invalid.
pub fn mint_worker_id(
    instance: &InstanceId,
    random_bytes: [u8; 16],
) -> Result<WorkerId, NameError> {
    let uuid = AttemptId::from_random_bytes(random_bytes);
    WorkerId::try_new(format!("{}{uuid}", instance.worker_name()))
}

/// Mints a random [`WorkerId`] formatted as `{instance}-{uuid}` using OS entropy.
///
/// # Errors
///
/// Returns [`WorkerIdError`] if randomness cannot be read or the identifier is invalid.
pub fn mint_random_worker_id(instance: &InstanceId) -> Result<WorkerId, WorkerIdError> {
    let uuid = AttemptId::generate()?;
    Ok(WorkerId::try_new(format!(
        "{}{uuid}",
        instance.worker_name()
    ))?)
}

/// Registration payload for a newly connected worker generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRegistration {
    /// Physical instance hosting this worker process.
    pub instance: Arc<InstanceId>,
    /// Provider machine type of `instance`; `None` from workers that do not report it.
    pub instance_type: Option<Arc<InstanceType>>,
    /// Fleet name the worker belongs to.
    pub fleet: FleetName,
    /// Worker Gang package version string.
    pub gang_version: String,
    /// Registered worker properties (`FleetProperties::worker_properties()`).
    pub properties: BTreeMap<String, String>,
    /// Registered ledger capacity (oversubscribed CPU, post-reserve memory, action disk).
    pub capacity: ActionResources,
    /// Effective per-action resource ceilings enforced by the worker's fleet.
    pub ceilings: ActionResources,
    /// Maximum concurrent attempts accepted by this worker (`None` means unlimited).
    pub max_inflight: Option<NonZeroU32>,
    /// Temporary registration ceiling, including zero when every slot is retiring.
    pub effective_max_inflight: Option<u32>,
    /// Whether this worker serves at most a single action and then exits.
    pub single_use: bool,
    /// Operational action environment reported by this worker, if valid.
    pub environment: Option<ActionEnvironment>,
    /// Deterministic 16-byte UUID seed for minting the worker's [`WorkerId`].
    pub uuid_bytes: [u8; 16],
}

/// Errors returned by [`WorkerRegistry::register`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RegistrationError {
    /// The worker named a fleet missing from the catalog.
    #[error("unknown fleet `{fleet}`")]
    UnknownFleet {
        /// The unrecognized fleet name.
        fleet: FleetName,
    },
    /// Minting the [`WorkerId`] from the instance name failed.
    #[error("invalid worker identifier: {0}")]
    InvalidWorkerId(#[from] NameError),
    /// The generated [`WorkerId`] collided with an active worker.
    #[error("duplicate worker id `{id}`")]
    DuplicateWorkerId {
        /// The colliding worker identifier.
        id: WorkerId,
    },
    /// The worker slab reached `u32::MAX` entries.
    #[error("worker slab capacity exhausted")]
    SlabFull,
}

/// A connected worker generation tracked by [`WorkerRegistry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerLoadSnapshot {
    /// Observed CPU burn over the latest 1-second sampling interval.
    pub observed_cpu_millicores: u64,
    /// CPU use over the latest 1-second sampling interval by attempts whose reservations are not
    /// protected.
    pub non_guaranteed_observed_cpu_millicores: u64,
    /// CPU pressure percentage.
    pub cpu_psi_percent: u32,
    /// Whether CPU pressure is latched.
    pub cpu_saturated: bool,
    /// CPU available for reclamation.
    pub reclaimable_cpu_millicores: u64,
    /// Monotonic sequence of this sample.
    pub sample_seq: u64,
    /// Host CPU in millicores that belongs to no attempt: zero from a worker that does not report
    /// it.
    pub unattributed_cpu_millicores: u64,
    /// Gate and interactive admission facts, absent on workers with pool-only telemetry.
    pub higher_tier_cpu: Option<HigherTierCpuLoad>,
}

/// What a worker's load report says one running attempt used over its last five samples.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptCpuReport {
    /// The attempt the figure is about.
    pub attempt_id: gang_types::AttemptId,
    /// Mean use in millicores over the last five samples.
    pub millicores: u64,
    /// Whether co-residents were denying the attempt its reserved share, so the mean is too low.
    pub starved: bool,
}

/// One running attempt as its worker's CPU admission counts it. The controller owns the set: an
/// attempt enters at dispatch and leaves the sum the moment it ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AttemptCpu {
    assign_seq: u64,
    tier: PriorityTier,
    guaranteed: bool,
    reserved: u64,
    /// What the attempt is expected to use, fixed at dispatch from its action's history.
    expected: u64,
    /// What the worker's latest report measured, over the attempt's last five samples. `None`
    /// until the attempt has been sampled that long and whenever the report omits it.
    measured: Option<u64>,
    starved: bool,
}

impl AttemptCpu {
    /// The CPU this attempt adds to its worker's use.
    fn cost(&self) -> u64 {
        let measured = self.measured.unwrap_or(0);
        if self.guaranteed {
            return self.reserved.max(measured);
        }
        match self.measured {
            Some(_) if !self.starved => measured,
            Some(_) => measured.max(self.expected),
            None => self.expected,
        }
    }
}

/// Admission facts after discounting measured CPU use of lower priority tiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierCpuLoad {
    /// Measured CPU use after discounting lower-tier work.
    pub observed_millicores: u64,
    /// Whether the worker is saturated for this tier.
    pub saturated: bool,
    /// Measured CPU use by unprotected attempts at or above this tier.
    pub elastic_millicores: u64,
    /// CPU pressure after discounting lower-tier work, when available.
    pub cpu_psi_percent: Option<u8>,
}

/// CPU admission facts for Gate and Interactive, kept inline in worker heartbeat messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HigherTierCpuLoad {
    observed: [u64; 2],
    elastic: [u64; 2],
    saturated: [bool; 2],
    cpu_psi_percent: [Option<u8>; 2],
}

impl HigherTierCpuLoad {
    /// Combines both higher-tier views from one worker sample.
    #[must_use]
    pub const fn new(gate: TierCpuLoad, interactive: TierCpuLoad) -> Self {
        Self {
            observed: [gate.observed_millicores, interactive.observed_millicores],
            elastic: [gate.elastic_millicores, interactive.elastic_millicores],
            saturated: [gate.saturated, interactive.saturated],
            cpu_psi_percent: [gate.cpu_psi_percent, interactive.cpu_psi_percent],
        }
    }

    fn for_tier(&self, tier: PriorityTier) -> Option<TierCpuLoad> {
        let index = tier.dispatch_index();
        Some(TierCpuLoad {
            observed_millicores: *self.observed.get(index)?,
            elastic_millicores: *self.elastic.get(index)?,
            saturated: *self.saturated.get(index)?,
            cpu_psi_percent: *self.cpu_psi_percent.get(index)?,
        })
    }
}

impl WorkerLoadSnapshot {
    pub(crate) fn tier_cpu(&self, tier: PriorityTier) -> Option<TierCpuLoad> {
        self.higher_tier_cpu.as_ref()?.for_tier(tier)
    }

    /// CPU measured in use as seen by `tier`; tiers without their own reading see the whole pool.
    pub(crate) fn observed_millicores(&self, tier: PriorityTier) -> u64 {
        self.tier_cpu(tier)
            .map_or(self.observed_cpu_millicores, |facts| {
                facts.observed_millicores
            })
    }
}

/// CPU millicores summed over one fleet's connected workers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FleetCpu {
    /// Physical capacity.
    pub capacity: u64,
    /// Reserved by the workers' ledgers.
    pub reserved: u64,
    /// Measured in use by the latest load samples. Workers without a sample add nothing, so
    /// this is a lower bound while any worker is unsampled.
    pub observed: u64,
}

/// Partition of a fleet's unreserved (idle) capacity by why it is available or withheld.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleKind {
    /// Unheld workers accepting assignments: genuinely free capacity.
    Free,
    /// Workers pinned by a headroom hold while draining for a queued head.
    Held,
    /// Workers blocked from assignment by drain, cordon, standby, pause, or single-use exhaustion.
    Draining,
}

impl IdleKind {
    /// All idle-capacity partitions in fixed emission order.
    pub const ALL: [Self; 3] = [Self::Free, Self::Held, Self::Draining];

    /// Stable metric dimension value for `kind`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Free => "free",
            Self::Held => "held",
            Self::Draining => "draining",
        }
    }
}

/// Unreserved capacity and empty-worker count for one [`IdleKind`] partition of a fleet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IdleSlice {
    /// Connected workers in this partition with zero inflight attempts.
    pub idle_workers: u64,
    /// Unreserved CPU millicores (`ledger.free().cpu_millicores`) summed over this partition.
    pub cpu_millicores: u64,
    /// Unreserved memory bytes (`ledger.free().memory`) summed over this partition.
    pub memory_bytes: u64,
}

/// Unreserved (idle) capacity and empty-worker counts for one fleet, partitioned into genuinely
/// free, held-for-drain, and draining workers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FleetIdleCapacity {
    /// Unheld workers accepting assignments.
    pub free: IdleSlice,
    /// Workers pinned by a headroom hold.
    pub held: IdleSlice,
    /// Workers blocked from new assignments by drain/cordon/standby/pause/exhaustion.
    pub draining: IdleSlice,
}

impl FleetIdleCapacity {
    /// Returns the slice for `kind`.
    #[must_use]
    pub const fn slice(self, kind: IdleKind) -> IdleSlice {
        match kind {
            IdleKind::Free => self.free,
            IdleKind::Held => self.held,
            IdleKind::Draining => self.draining,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct TierReservation {
    total: u64,
    protected: u64,
}

/// A connected worker generation tracked by [`WorkerRegistry`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Worker {
    /// Controller-minted identifier starting with `{instance}-`.
    pub id: WorkerId,
    /// Catalog index of the worker's fleet.
    pub fleet: usize,
    /// Name of the worker's fleet.
    pub fleet_name: FleetName,
    /// Physical instance hosting this worker generation.
    pub instance: Arc<InstanceId>,
    /// Provider machine type of `instance`, when the worker reports it.
    pub instance_type: Option<Arc<InstanceType>>,
    /// Monotonic generation sequence within the physical instance.
    pub instance_generation_seq: u64,
    /// Reported Gang package version string.
    pub gang_version: String,
    /// Registered worker properties.
    pub properties: BTreeMap<String, String>,
    /// Operational action environment reported by this worker.
    environment: Option<ActionEnvironment>,
    /// Effective per-action resource ceilings.
    pub ceilings: ActionResources,
    /// Capacity and reservation conservation ledger.
    pub ledger: WorkerLedger,
    /// Currently active (`Offered` or `Running`) attempts on this worker.
    pub inflight_attempts: u32,
    /// Currently active gate-tier (`priority >= 200`) attempts on this worker.
    pub gate_running: u32,
    /// Maximum concurrent attempts allowed (`None` = unlimited).
    pub max_inflight: Option<NonZeroU32>,
    effective_max_inflight: Option<u32>,
    /// Active drain, cordon, controller, and pause sources; changed only through the registry,
    /// which keeps the fleets' serving counts right.
    drain: DrainSources,
    /// Monotonic sequence stamped on each assignment for LRU tie-breaking.
    pub last_assigned_seq: u64,
    /// Last monotonic/wall timestamp when this worker spoke to the scheduler.
    pub last_seen: Now,
    /// Timestamp when this worker generation registered.
    pub registered_at: Now,
    /// Latest store counters reported in `KeepAlive`.
    pub cache_stats: Option<WorkerCacheStats>,
    /// Last sampled load from this worker.
    pub live_load: Option<WorkerLoadSnapshot>,
    /// Highest tier currently blocked by CPU pressure.
    pub cpu_pressure_hold: Option<PriorityTier>,
    cpu_reservations: [TierReservation; PriorityTier::DISPATCH_ORDER.len()],
    /// The running attempts CPU admission counts.
    cpu_attempts: Vec<AttemptCpu>,
    /// Whether the worker's reports list its attempts' CPU; one that predates the list does not.
    reports_attempt_cpu: bool,
    /// Last accepted CPU sample sequence.
    pub last_load_sample_seq: u64,
    cpu_tuning: gang_config::CpuTuning,
    flags: WorkerFlags,
}

impl Worker {
    fn release_cpu(&mut self, cpu: u64, tier: PriorityTier, guaranteed: bool, assign_seq: u64) {
        let reserved = &mut self.cpu_reservations[tier.dispatch_index()];
        reserved.total = reserved.total.saturating_sub(cpu);
        if guaranteed {
            reserved.protected = reserved.protected.saturating_sub(cpu);
        }
        self.cpu_attempts
            .retain(|attempt| attempt.assign_seq != assign_seq);
        self.inflight_attempts = self.inflight_attempts.saturating_sub(1);
        if tier.is_gate() {
            self.gate_running = self.gate_running.saturating_sub(1);
        }
    }

    /// Takes a worker's load report. `measured` is what the report says each attempt used, as
    /// `(assign_seq, millicores, starved)`: an attempt it omits counts what it is expected to use,
    /// so new attempts, reordered messages and a new controller need no bookkeeping. Returns whether
    /// the worker is no longer CPU blocked.
    pub(crate) fn accept_load(
        &mut self,
        load: WorkerLoadSnapshot,
        measured: Option<&[(u64, u64, bool)]>,
    ) -> bool {
        if load.sample_seq <= self.last_load_sample_seq {
            return false;
        }
        self.last_load_sample_seq = load.sample_seq;
        self.reports_attempt_cpu = measured.is_some();
        for attempt in &mut self.cpu_attempts {
            let report = measured
                .unwrap_or_default()
                .iter()
                .find(|(assign_seq, _, _)| *assign_seq == attempt.assign_seq);
            attempt.measured = report.map(|&(_, millicores, _)| millicores);
            attempt.starved = report.is_some_and(|&(_, _, starved)| starved);
        }
        self.cpu_pressure_hold = PriorityTier::DISPATCH_ORDER.into_iter().find(|&tier| {
            load.tier_cpu(tier)
                .map_or(load.cpu_saturated, |budget| budget.saturated)
        });
        self.live_load = Some(load);
        !self.is_cpu_blocked(PriorityTier::Gate)
    }

    /// Returns whether pressure blocks this tier while another attempt is computing.
    #[must_use]
    pub fn is_cpu_blocked(&self, tier: PriorityTier) -> bool {
        self.inflight_attempts > 0 && self.cpu_pressure_hold.is_some_and(|held| tier <= held)
    }

    pub(crate) fn hold_cpu(&mut self, tier: PriorityTier) {
        self.cpu_pressure_hold = Some(self.cpu_pressure_hold.map_or(tier, |held| held.max(tier)));
    }

    fn cpu_reserved_at_or_above(&self, tier: PriorityTier) -> TierReservation {
        self.cpu_reservations[..=tier.dispatch_index()].iter().fold(
            TierReservation::default(),
            |sum, tier| TierReservation {
                total: sum.total.saturating_add(tier.total),
                protected: sum.protected.saturating_add(tier.protected),
            },
        )
    }

    /// CPU reserved by active attempts with protected reservations across all tiers.
    #[must_use]
    pub fn guaranteed_cpu_millicores(&self) -> u64 {
        self.cpu_reserved_at_or_above(PriorityTier::Background)
            .protected
    }

    /// CPU measured in use across all tiers by the latest load sample, if the worker has one.
    #[must_use]
    pub fn observed_cpu_millicores(&self) -> Option<u64> {
        self.live_load
            .map(|load| load.observed_millicores(PriorityTier::Background))
    }

    /// What `attempt` adds to the use `tier` sees. Guaranteed attempts of every tier count, as do
    /// elastic ones of the tier and above; a lower tier's elastic attempt is discounted once the
    /// worker has measured it (or, on a legacy worker omitting `attempt_cpu`, when the worker
    /// supplies `tier_cpu` facts that already retain unmeasured lower-tier work), because the tier
    /// above takes its cores when it needs them, and stays charged until then.
    fn counted_cpu(
        &self,
        attempt: &AttemptCpu,
        tier: PriorityTier,
        load: &WorkerLoadSnapshot,
    ) -> u64 {
        let lower_elastic =
            !attempt.guaranteed && attempt.tier.dispatch_index() > tier.dispatch_index();
        let discounted = lower_elastic
            && if self.reports_attempt_cpu {
                attempt.measured.is_some()
            } else {
                load.tier_cpu(tier).is_some()
            };
        if discounted { 0 } else { attempt.cost() }
    }

    /// The CPU in use on this worker as `tier` sees it: what its running attempts use now plus
    /// what belongs to no attempt. An attempt that ended is gone from the sum; one that has not
    /// been measured counts what it is expected to use. A worker that does not report its attempts
    /// is read as its latest 1-second pool use, or the expected use of its attempts when that is
    /// more.
    fn used_cpu(&self, tier: PriorityTier, load: &WorkerLoadSnapshot) -> u64 {
        let attempts = self
            .cpu_attempts
            .iter()
            .map(|attempt| self.counted_cpu(attempt, tier, load))
            .fold(0_u64, u64::saturating_add);
        if self.reports_attempt_cpu {
            load.unattributed_cpu_millicores.saturating_add(attempts)
        } else {
            load.observed_millicores(tier).max(attempts)
        }
    }

    /// The CPU in use on this worker as `tier` sees it, once the worker has reported a load.
    #[must_use]
    pub fn used_cpu_millicores(&self, tier: PriorityTier) -> Option<u64> {
        self.live_load
            .as_ref()
            .map(|load| self.used_cpu(tier, load))
    }

    /// Returns the CPU allowance components for `tier`: non-overcommitted `base_free`,
    /// headroom-bounded `reclaimed` slack, and the `max_reclaimed_cpu_ratio` ceiling bounds.
    fn cpu_budget(&self, tier: PriorityTier) -> (u64, u64, u64, u64) {
        let physical = self.ledger.capacity().cpu_millicores;
        let physical_free = self.ledger.free().cpu_millicores;
        if self.inflight_attempts == 0 {
            return (physical_free, 0, 0, physical);
        }
        if self.is_cpu_blocked(tier) {
            return (0, 0, 0, 0);
        }
        let Some(load) = self.live_load.as_ref() else {
            return (physical_free, 0, 0, physical);
        };
        let facts = load.tier_cpu(tier);
        let reserved =
            self.cpu_reserved_at_or_above(facts.map_or(PriorityTier::Background, |_| tier));
        let used = self.used_cpu(tier, load);
        let headroom = if used == 0 {
            0
        } else {
            u64::try_from(u128::from(physical) * u128::from(self.cpu_tuning.headroom_percent) / 100)
                .unwrap_or(u64::MAX)
        };
        let base_free = physical_free.min(physical.saturating_sub(used));
        let spare = physical.saturating_sub(headroom).saturating_sub(used);
        let reclaimed = if facts.is_some() || (self.reports_attempt_cpu && !load.cpu_saturated) {
            spare
        } else if load.cpu_saturated {
            0
        } else {
            spare.min(load.reclaimable_cpu_millicores)
        };
        let ceiling =
            physical.saturating_mul(u64::from(self.cpu_tuning.max_reclaimed_cpu_ratio.get()));
        (base_free, reclaimed, reserved.total, ceiling)
    }

    /// Returns CPU available to a new assignment, including measured slack in elastic reservations.
    #[must_use]
    pub fn effective_cpu_free(&self, tier: PriorityTier) -> u64 {
        let (base_free, reclaimed, reserved_total, ceiling) = self.cpu_budget(tier);
        base_free
            .max(reclaimed)
            .min(ceiling.saturating_sub(reserved_total))
    }

    /// Checks whether a candidate attempt fits this worker's CPU allowance and
    /// `max_reclaimed_cpu_ratio` ceiling against its full `reservation_cpu`. A candidate fits if
    /// it stays within `ceiling` and either fits strictly within unreserved physical capacity
    /// (`reservation_cpu <= base_free`, without overcommit or headroom) or fits within
    /// headroom-bounded `reclaimed` slack (`fit_cpu <= reclaimed`). Returns `Ok(fit_cpu)` when
    /// admitted, or `Err(fit_cpu)` when rejected so callers can distinguish saturation from
    /// physical capacity.
    pub(crate) fn check_cpu_fit(
        &self,
        reservation_cpu: u64,
        tier: PriorityTier,
        guaranteed: bool,
        expected_cpu: u64,
    ) -> Result<u64, u64> {
        let fit_cpu = if guaranteed || self.live_load.is_none() {
            reservation_cpu
        } else {
            expected_cpu
        };
        if self.inflight_attempts == 0 || self.live_load.is_none() {
            return if reservation_cpu <= self.ledger.free().cpu_millicores {
                Ok(fit_cpu)
            } else {
                Err(reservation_cpu)
            };
        }
        if self.is_cpu_blocked(tier) {
            return Err(fit_cpu);
        }
        let (base_free, reclaimed, reserved_total, ceiling) = self.cpu_budget(tier);
        if reserved_total.saturating_add(reservation_cpu) > ceiling {
            return Err(fit_cpu);
        }
        if reservation_cpu <= base_free || fit_cpu <= reclaimed {
            Ok(fit_cpu)
        } else {
            Err(fit_cpu)
        }
    }

    /// The worker's drain, cordon, standby and pause sources.
    #[must_use]
    pub const fn drain(&self) -> DrainSources {
        self.drain
    }

    /// The rootfs identity the worker reported, if any.
    #[must_use]
    pub const fn environment(&self) -> Option<&ActionEnvironment> {
        self.environment.as_ref()
    }

    /// Whether the worker keeps its rootfs identity served: it is not being retired for good.
    /// Controller handoff, standby and pause are holds, not a loss of
    /// service, so the exact complement of [`DrainSources::is_retiring`] counts.
    #[must_use]
    pub const fn serves_work(&self) -> bool {
        !self.drain().is_retiring()
    }

    /// Returns `true` when the worker's `gang_version` matches the controller's build.
    #[must_use]
    pub const fn is_current_build(&self) -> bool {
        self.flags.get(WorkerFlags::CURRENT_BUILD)
    }

    /// Returns `true` when this worker is configured for single-use execution.
    #[must_use]
    pub const fn is_single_use(&self) -> bool {
        self.flags.get(WorkerFlags::SINGLE_USE)
    }

    /// Returns `true` when a single-use worker has already executed or retired its single action.
    #[must_use]
    pub const fn is_single_use_exhausted(&self) -> bool {
        self.flags.get(WorkerFlags::SINGLE_USE_EXHAUSTED)
    }

    /// Returns `true` when a `Decline(DiskShortage)` hold awaits the next `KeepAlive`.
    #[must_use]
    pub const fn has_disk_hold(&self) -> bool {
        self.flags.get(WorkerFlags::DISK_HOLD)
    }

    /// Returns whether this worker can drain to an empty ledger for a headroom hold: it accepts
    /// assignments, and a single-use worker has neither started nor retired its action.
    pub(crate) fn can_drain(&self) -> bool {
        !self.drain().blocks_assignment()
            && (!self.is_single_use()
                || (!self.is_single_use_exhausted() && self.inflight_attempts == 0))
    }

    /// Returns `true` when the worker has an available concurrent attempt slot.
    #[must_use]
    pub fn has_inflight_slot(&self) -> bool {
        if self.is_single_use() && (self.is_single_use_exhausted() || self.inflight_attempts > 0) {
            return false;
        }
        match self.slot_ceiling() {
            Some(max) => self.inflight_attempts < max,
            None => true,
        }
    }

    pub(crate) fn slot_ceiling(&self) -> Option<u32> {
        self.max_inflight.map(|limit| {
            self.effective_max_inflight
                .unwrap_or(limit.get())
                .min(limit.get())
        })
    }

    pub(crate) fn update_effective_slots(&mut self, reported: u32) -> bool {
        let before = self.slot_ceiling();
        self.effective_max_inflight = Some(reported);
        self.slot_ceiling() > before
    }

    /// Returns `true` when the worker's drain state, disk hold, and slot limit allow
    /// scheduling new work onto it (before checking an operation's fleet/resource fit).
    #[must_use]
    pub fn is_available_for_dispatch(&self) -> bool {
        !self.drain().blocks_assignment()
            && !self.has_disk_hold()
            && !self.is_cpu_blocked(PriorityTier::Gate)
            && self.has_inflight_slot()
    }
}

/// Physical instance state shared across overlapping worker renewal generations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceState {
    /// Currently connected worker generations for this `(fleet, instance)`.
    pub generations: Vec<WorkerKey>,
    /// Persistent operator/reconciler drain intent for this physical instance.
    pub draining: bool,
    /// Persistent cordon state (replacement) for this physical instance.
    pub cordoned: bool,
    /// Latest authoritative ledger CPU capacity fact (in millicores) reported by this instance.
    pub cpu_capacity_millicores: Option<u64>,
    /// Latest authoritative physical/post-reserve memory capacity fact reported by this instance.
    pub memory_capacity: Option<Bytes>,
    /// Latest authoritative physical action disk capacity fact reported by this instance.
    pub disk_capacity: Option<Bytes>,
    capacity_fact_seq: u64,
    next_generation_seq: u64,
}

impl Default for InstanceState {
    fn default() -> Self {
        Self {
            generations: Vec::new(),
            draining: false,
            cordoned: false,
            cpu_capacity_millicores: None,
            memory_capacity: None,
            disk_capacity: None,
            capacity_fact_seq: 0,
            next_generation_seq: 1,
        }
    }
}

/// Slab-indexed registry of connected worker generations and physical instance state.
#[derive(Debug, Clone)]
pub struct WorkerRegistry {
    slab: Slab<Worker>,
    by_id: BTreeMap<WorkerId, WorkerKey>,
    by_fleet: Vec<Vec<WorkerKey>>,
    instances: BTreeMap<(usize, Arc<InstanceId>), InstanceState>,
    fleet_lookup: HashMap<String, usize>,
    /// Each fleet's configured rootfs identity, by catalog index; absent when it declares none.
    targets: Vec<Option<ActionEnvironment>>,
    /// How many workers that are not being retired report each rootfs identity, by fleet.
    serving: Vec<BTreeMap<ActionEnvironment, u32>>,
    /// Identities whose serving count in some fleet fell to zero since [`Self::take_crossed`].
    lost: BTreeSet<ActionEnvironment>,
    /// Identities whose serving count in some fleet rose from zero since [`Self::take_crossed`].
    regained: BTreeSet<ActionEnvironment>,
    /// Fleets where capacity was released or a worker came, left or changed eligibility since
    /// [`Self::take_released`], so a held action may now start sooner than projected.
    released: FleetSet,
    next_assign_seq: u64,
    cpu_tuning: gang_config::CpuTuning,
    dispatch_limits: Vec<u32>,
    dispatch_hosts: HashSet<Arc<InstanceId>>,
}

impl Default for WorkerRegistry {
    fn default() -> Self {
        Self {
            slab: Slab::new(),
            by_id: BTreeMap::new(),
            by_fleet: vec![Vec::new(); MAX_FLEETS],
            instances: BTreeMap::new(),
            fleet_lookup: HashMap::new(),
            targets: Vec::new(),
            serving: Vec::new(),
            lost: BTreeSet::new(),
            regained: BTreeSet::new(),
            released: FleetSet::EMPTY,
            next_assign_seq: 1,
            cpu_tuning: gang_config::CpuTuning::default(),
            dispatch_limits: Vec::new(),
            dispatch_hosts: HashSet::new(),
        }
    }
}

impl WorkerRegistry {
    pub(crate) fn set_cpu_tuning(&mut self, tuning: gang_config::CpuTuning) {
        self.cpu_tuning = tuning;
    }

    pub(crate) fn set_dispatch_limits(&mut self, limits: &[u32]) {
        self.dispatch_limits = limits.to_vec();
    }

    pub(crate) fn fleet_count(&self) -> usize {
        self.by_fleet.len()
    }

    pub(crate) fn fleet_index(&self, fleet: &FleetName) -> Option<usize> {
        self.fleet_lookup.get(fleet.as_str()).copied()
    }

    pub(crate) fn reserve_dispatch_slot(&mut self, key: WorkerKey) {
        if self.dispatch_limits.is_empty() {
            return;
        }
        self.change_drain(key, |drain| drain.set(DrainSources::STANDBY, true));
    }

    pub(crate) fn exclude_from_dispatch(&mut self, key: WorkerKey) {
        if !self.dispatch_limits.is_empty() {
            self.change_drain(key, |drain| drain.set(DrainSources::PROVIDER_ABSENT, true));
        }
    }

    pub(crate) fn fill_dispatch_slots(
        &mut self,
        fleet: usize,
        preferred: Option<WorkerKey>,
        promoted: &mut Vec<WorkerKey>,
    ) {
        let Some(&limit) = self.dispatch_limits.get(fleet) else {
            return;
        };
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut hosts = std::mem::take(&mut self.dispatch_hosts);
        for &key in self.fleet_workers(fleet) {
            if let Some(worker) = self.get(key)
                && worker.drain().can_take_slot()
                && !worker.drain().is_standby()
            {
                hosts.insert(Arc::clone(&worker.instance));
            }
        }
        if let Some(key) = preferred {
            self.promote(key, limit, &mut hosts, promoted);
        }
        for index in 0..self.fleet_workers(fleet).len() {
            let key = self.fleet_workers(fleet)[index];
            self.promote(key, limit, &mut hosts, promoted);
        }
        hosts.clear();
        self.dispatch_hosts = hosts;
    }

    fn promote(
        &mut self,
        key: WorkerKey,
        limit: usize,
        hosts: &mut HashSet<Arc<InstanceId>>,
        promoted: &mut Vec<WorkerKey>,
    ) {
        let Some(worker) = self.get(key) else {
            return;
        };
        if worker.drain().can_take_slot()
            && worker.drain().is_standby()
            && (hosts.len() < limit || hosts.contains(&worker.instance))
        {
            hosts.insert(Arc::clone(&worker.instance));
            self.change_drain(key, |drain| drain.set(DrainSources::STANDBY, false));
            promoted.push(key);
        }
    }
    /// Creates an empty registry matching the fleets in `catalog`.
    ///
    /// # Errors
    ///
    /// Returns [`FleetCountError`] if `catalog.len() > MAX_FLEETS`.
    pub fn from_catalog(catalog: &FleetCatalog) -> Result<Self, FleetCountError> {
        let count = catalog.len();
        if count > MAX_FLEETS {
            return Err(FleetCountError { count });
        }
        let mut fleet_lookup = HashMap::with_capacity(count);
        let mut targets = Vec::with_capacity(count);
        for (index, fleet) in catalog.fleets().iter().enumerate() {
            fleet_lookup.insert(fleet.name().to_owned(), index);
            targets.push(
                fleet
                    .get(property::ACTION_ENVIRONMENT)
                    .and_then(|identity| identity.parse().ok()),
            );
        }
        Ok(Self {
            slab: Slab::new(),
            by_id: BTreeMap::new(),
            by_fleet: vec![Vec::new(); count],
            instances: BTreeMap::new(),
            fleet_lookup,
            targets,
            serving: vec![BTreeMap::new(); count],
            lost: BTreeSet::new(),
            regained: BTreeSet::new(),
            released: FleetSet::EMPTY,
            next_assign_seq: 1,
            cpu_tuning: gang_config::CpuTuning::default(),
            dispatch_limits: Vec::new(),
            dispatch_hosts: HashSet::new(),
        })
    }

    /// Whether `fleet` serves the rootfs identity `pin`: it launches it, or a worker of the fleet
    /// that is not being retired reports it.
    #[must_use]
    pub fn serves(&self, fleet: usize, pin: &ActionEnvironment) -> bool {
        self.targets.get(fleet).and_then(Option::as_ref) == Some(pin)
            || self
                .serving
                .get(fleet)
                .is_some_and(|serving| serving.contains_key(pin))
    }

    /// The distinct rootfs identities served by the fleets of `candidates`, sorted.
    #[must_use]
    pub fn served(&self, candidates: FleetSet) -> Vec<String> {
        let mut served: Vec<String> = candidates
            .into_iter()
            .flat_map(|fleet| {
                let launched = self.targets.get(fleet).into_iter().flatten();
                let reported = self.serving.get(fleet).into_iter().flat_map(BTreeMap::keys);
                launched.chain(reported)
            })
            .map(ToString::to_string)
            .collect();
        served.sort_unstable();
        served.dedup();
        served
    }

    /// The identities whose serving count in some fleet fell to zero, and those that rose from
    /// zero, since the last call.
    pub fn take_crossed(&mut self) -> (BTreeSet<ActionEnvironment>, BTreeSet<ActionEnvironment>) {
        (
            std::mem::take(&mut self.lost),
            std::mem::take(&mut self.regained),
        )
    }

    fn count_serving(&mut self, fleet: usize, identity: &ActionEnvironment, serving: bool) {
        if self.serving.len() <= fleet {
            self.serving.resize_with(fleet + 1, BTreeMap::new);
        }
        let counts = &mut self.serving[fleet];
        if serving {
            let count = counts.entry(identity.clone()).or_insert(0);
            *count += 1;
            if *count == 1 {
                self.regained.insert(identity.clone());
            }
        } else if let Some(count) = counts.get_mut(identity) {
            *count -= 1;
            if *count == 0 {
                counts.remove(identity);
                self.lost.insert(identity.clone());
            }
        }
    }

    /// Applies `change` to the worker's drain sources, keeping the serving counts right.
    pub(crate) fn change_drain(
        &mut self,
        key: WorkerKey,
        change: impl FnOnce(&mut DrainSources),
    ) -> bool {
        let Some(worker) = self.get_mut(key) else {
            return false;
        };
        let before = worker.serves_work();
        change(&mut worker.drain);
        let after = worker.serves_work();
        let fleet = worker.fleet;
        if before != after
            && let Some(identity) = worker.environment.clone()
        {
            self.count_serving(fleet, &identity, after);
        }
        self.released.insert(fleet);
        true
    }

    /// Whether capacity was released or a worker came, left or changed eligibility in `fleet`
    /// since the last call, which clears the mark.
    pub(crate) fn take_released(&mut self, fleet: usize) -> bool {
        self.released.remove(fleet)
    }

    fn mark_released(&mut self, key: WorkerKey) {
        if let Some(worker) = self.get(key) {
            self.released.insert(worker.fleet);
        }
    }

    /// Returns the number of connected worker generations.
    #[must_use]
    pub fn worker_count(&self) -> usize {
        self.slab.len()
    }

    /// Returns the number of tracked physical instances (including retained drain/cordon intents).
    #[must_use]
    pub fn instance_count(&self) -> usize {
        self.instances.len()
    }

    /// Borrows a connected worker by its generation-checked [`WorkerKey`].
    #[must_use]
    pub fn get(&self, key: WorkerKey) -> Option<&Worker> {
        self.slab.get(key.index, key.generation)
    }

    /// Mutably borrows a connected worker by its generation-checked [`WorkerKey`].
    pub fn get_mut(&mut self, key: WorkerKey) -> Option<&mut Worker> {
        self.slab.get_mut(key.index, key.generation)
    }

    /// Resolves a [`WorkerId`] to its [`WorkerKey`].
    #[must_use]
    pub fn lookup_id(&self, id: &WorkerId) -> Option<WorkerKey> {
        self.by_id.get(id).copied()
    }

    /// Returns the [`WorkerKey`]s of currently connected workers in `fleet`.
    #[must_use]
    pub fn fleet_workers(&self, fleet: usize) -> &[WorkerKey] {
        self.by_fleet.get(fleet).map_or(&[], Vec::as_slice)
    }

    /// Counts the workers in `fleet` that can drain for a headroom hold.
    #[must_use]
    pub fn drainable_workers(&self, fleet: usize) -> usize {
        self.fleet_workers(fleet)
            .iter()
            .filter_map(|&key| self.get(key))
            .filter(|worker| worker.can_drain())
            .count()
    }

    /// Borrows the [`InstanceState`] for `(fleet, instance)`, if present.
    #[must_use]
    pub fn instance_state(&self, fleet: usize, instance: &InstanceId) -> Option<&InstanceState> {
        self.instances
            .iter()
            .find(|((idx, id), _)| *idx == fleet && id.as_ref() == instance)
            .map(|(_, state)| state)
    }

    /// Sums the CPU facts of the connected workers in `fleet`.
    #[must_use]
    pub fn fleet_cpu(&self, fleet: usize) -> FleetCpu {
        let mut total = FleetCpu::default();
        for worker in self
            .fleet_workers(fleet)
            .iter()
            .filter_map(|&key| self.get(key))
        {
            total.capacity = total
                .capacity
                .saturating_add(worker.ledger.capacity().cpu_millicores);
            total.reserved = total
                .reserved
                .saturating_add(worker.ledger.reserved().cpu_millicores);
            total.observed = total
                .observed
                .saturating_add(worker.observed_cpu_millicores().unwrap_or(0));
        }
        total
    }

    /// Partitions the unreserved (idle) CPU, memory, and completely empty worker counts of
    /// `fleet`'s connected workers into genuinely free, held-for-drain, and draining slices.
    #[must_use]
    pub fn fleet_idle_capacity(
        &self,
        fleet: usize,
        is_held: impl Fn(WorkerKey) -> bool,
    ) -> FleetIdleCapacity {
        let mut total = FleetIdleCapacity::default();
        for &key in self.fleet_workers(fleet) {
            let Some(worker) = self.get(key) else {
                continue;
            };
            let slice = if worker.drain().blocks_assignment() || worker.is_single_use_exhausted() {
                &mut total.draining
            } else if is_held(key) {
                &mut total.held
            } else {
                &mut total.free
            };
            if worker.inflight_attempts == 0 {
                slice.idle_workers = slice.idle_workers.saturating_add(1);
            }
            let free = worker.ledger.free();
            slice.cpu_millicores = slice.cpu_millicores.saturating_add(free.cpu_millicores);
            slice.memory_bytes = slice.memory_bytes.saturating_add(free.memory.get());
        }
        total
    }

    /// Iterates over all connected workers in ascending [`WorkerId`] order.
    pub fn workers_sorted(&self) -> impl Iterator<Item = (WorkerKey, &Worker)> {
        self.by_id
            .values()
            .filter_map(|&key| self.get(key).map(|worker| (key, worker)))
    }

    /// Registers a new worker generation, deduplicating physical instance state by `(fleet,
    /// instance)`.
    ///
    /// # Errors
    ///
    /// Returns [`RegistrationError`] when the fleet is unknown, [`WorkerId`] minting fails or
    /// collides, or the worker slab is full.
    pub fn register(
        &mut self,
        now: Now,
        expected_gang_version: &str,
        controller_draining: bool,
        registration: WorkerRegistration,
    ) -> Result<WorkerKey, RegistrationError> {
        let Some(&fleet) = self.fleet_lookup.get(registration.fleet.as_str()) else {
            return Err(RegistrationError::UnknownFleet {
                fleet: registration.fleet,
            });
        };

        let id = mint_worker_id(&registration.instance, registration.uuid_bytes)?;
        if self.by_id.contains_key(&id) {
            return Err(RegistrationError::DuplicateWorkerId { id });
        }

        let instance_key = (fleet, Arc::clone(&registration.instance));
        let instance_entry = self.instances.entry(instance_key).or_default();
        let instance_generation_seq = instance_entry.next_generation_seq;
        instance_entry.next_generation_seq = instance_entry.next_generation_seq.saturating_add(1);
        instance_entry.cpu_capacity_millicores = Some(registration.capacity.cpu_millicores);
        instance_entry.memory_capacity = Some(registration.capacity.memory);
        instance_entry.disk_capacity = Some(registration.capacity.disk);
        instance_entry.capacity_fact_seq = instance_generation_seq;

        let mut drain = DrainSources::default();
        drain.set(DrainSources::INSTANCE, instance_entry.draining);
        drain.set(DrainSources::CORDON, instance_entry.cordoned);
        drain.set(DrainSources::CONTROLLER, controller_draining);
        drain.set(
            DrainSources::STANDBY,
            self.dispatch_limits.get(fleet).is_some(),
        );

        let mut flags = WorkerFlags::default();
        flags.set(
            WorkerFlags::CURRENT_BUILD,
            registration.gang_version == expected_gang_version,
        );
        flags.set(WorkerFlags::SINGLE_USE, registration.single_use);

        let worker = Worker {
            id: id.clone(),
            fleet,
            fleet_name: registration.fleet,
            instance: registration.instance,
            instance_type: registration.instance_type,
            instance_generation_seq,
            gang_version: registration.gang_version,
            properties: registration.properties,
            environment: registration.environment,
            ceilings: registration.ceilings,
            ledger: WorkerLedger::new(registration.capacity),
            inflight_attempts: 0,
            gate_running: 0,
            max_inflight: registration.max_inflight,
            effective_max_inflight: registration.effective_max_inflight,
            drain,
            last_assigned_seq: 0,
            last_seen: now,
            registered_at: now,
            cache_stats: None,
            live_load: None,
            cpu_pressure_hold: None,
            cpu_reservations: [TierReservation::default(); PriorityTier::DISPATCH_ORDER.len()],
            cpu_attempts: Vec::new(),
            reports_attempt_cpu: false,
            last_load_sample_seq: 0,
            cpu_tuning: self.cpu_tuning,
            flags,
        };

        let Some((index, generation)) = self.slab.insert(worker) else {
            return Err(RegistrationError::SlabFull);
        };
        let key = WorkerKey { index, generation };
        instance_entry.generations.push(key);
        self.by_id.insert(id, key);
        if let Some(fleet_list) = self.by_fleet.get_mut(fleet) {
            fleet_list.push(key);
        }
        self.released.insert(fleet);
        if let Some(worker) = self.slab.get(index, generation)
            && worker.serves_work()
            && let Some(identity) = worker.environment.clone()
        {
            self.count_serving(fleet, &identity, true);
        }
        Ok(key)
    }

    /// Disconnects and removes a worker generation while preserving persistent instance drain/cordon
    /// intents.
    pub fn disconnect(&mut self, key: WorkerKey) -> Option<Worker> {
        let worker = self.slab.remove(key.index, key.generation)?;
        self.released.insert(worker.fleet);
        if worker.serves_work()
            && let Some(identity) = &worker.environment
        {
            self.count_serving(worker.fleet, identity, false);
        }
        if self.by_id.get(&worker.id) == Some(&key) {
            self.by_id.remove(&worker.id);
        }
        if let Some(fleet_list) = self.by_fleet.get_mut(worker.fleet) {
            fleet_list.retain(|&entry| entry != key);
        }
        let instance_key = (worker.fleet, Arc::clone(&worker.instance));
        let remove_instance = if let Some(state) = self.instances.get_mut(&instance_key) {
            state.generations.retain(|&entry| entry != key);
            state.generations.is_empty() && !state.draining && !state.cordoned
        } else {
            false
        };
        if remove_instance {
            self.instances.remove(&instance_key);
        }
        Some(worker)
    }

    /// Updates `last_seen`, clears any `DiskShortage` hold, refreshes cache stats, and applies
    /// authoritative memory capacity facts when sent by the latest generation.
    ///
    /// Returns `Some(cleared_disk_hold)` if `key` is live, where `cleared_disk_hold` is `true`
    /// when a prior `DiskShortage` hold was lifted.
    pub fn on_keepalive(
        &mut self,
        key: WorkerKey,
        now: Now,
        cache: Option<WorkerCacheStats>,
        memory_capacity: Option<Bytes>,
    ) -> Option<bool> {
        let (fleet, instance, gen_seq, had_hold) = {
            let worker = self.get_mut(key)?;
            worker.last_seen = now;
            let had_hold = worker.has_disk_hold();
            worker.flags.set(WorkerFlags::DISK_HOLD, false);
            if let Some(stats) = cache {
                worker.cache_stats = Some(stats);
            }
            (
                worker.fleet,
                Arc::clone(&worker.instance),
                worker.instance_generation_seq,
                had_hold,
            )
        };

        if let Some(memory) = memory_capacity {
            let instance_key = (fleet, instance);
            let generations_to_update = if let Some(state) = self.instances.get_mut(&instance_key) {
                if gen_seq >= state.capacity_fact_seq {
                    state.memory_capacity = Some(memory);
                    state.capacity_fact_seq = gen_seq;
                    Some(state.generations.clone())
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(generations) = generations_to_update {
                for gen_key in generations {
                    if let Some(worker) = self.get_mut(gen_key) {
                        worker.ledger.update_memory_capacity(memory);
                    }
                }
                self.released.insert(fleet);
            }
        }
        if had_hold {
            self.released.insert(fleet);
        }
        Some(had_hold)
    }

    /// Marks `key` as holding on disk (`Decline(DiskShortage)`) until its next `KeepAlive`.
    pub fn set_disk_hold(&mut self, key: WorkerKey) -> bool {
        let Some(worker) = self.get_mut(key) else {
            return false;
        };
        worker.flags.set(WorkerFlags::DISK_HOLD, true);
        true
    }

    /// Marks `key` as `GoingAway` (no new assignments).
    pub fn set_going_away(&mut self, key: WorkerKey) -> bool {
        self.change_drain(key, |drain| drain.set(DrainSources::GOING_AWAY, true))
    }

    /// Updates controller-wide draining state on `key`.
    pub fn set_controller_draining(&mut self, key: WorkerKey, draining: bool) -> bool {
        self.change_drain(key, |drain| drain.set(DrainSources::CONTROLLER, draining))
    }

    /// Updates the paused state on `key`.
    pub fn set_paused(&mut self, key: WorkerKey, paused: bool) -> bool {
        self.change_drain(key, |drain| drain.set(DrainSources::PAUSED, paused))
    }

    /// Applies persistent drain intent to `(fleet, instance)` and all connected generations.
    ///
    /// Returns the keys of currently connected generations whose drain state applies.
    pub fn set_instance_draining(
        &mut self,
        fleet: usize,
        instance: &Arc<InstanceId>,
        draining: bool,
    ) -> Vec<WorkerKey> {
        let key = (fleet, Arc::clone(instance));
        let generations = if draining {
            let state = self.instances.entry(key).or_default();
            state.draining = true;
            state.generations.clone()
        } else if let Some(state) = self.instances.get_mut(&key) {
            state.draining = false;
            let gens = state.generations.clone();
            if state.generations.is_empty() && !state.cordoned {
                self.instances.remove(&key);
            }
            gens
        } else {
            Vec::new()
        };

        for &worker_key in &generations {
            self.change_drain(worker_key, |drain| {
                drain.set(DrainSources::INSTANCE, draining);
            });
        }
        generations
    }

    /// Applies persistent cordon state to `(fleet, instance)` and all connected generations.
    ///
    /// Returns the keys of currently connected generations whose cordon state applies.
    pub fn set_instance_cordon(
        &mut self,
        fleet: usize,
        instance: &Arc<InstanceId>,
        cordoned: bool,
    ) -> Vec<WorkerKey> {
        let key = (fleet, Arc::clone(instance));
        let generations = if cordoned {
            let state = self.instances.entry(key).or_default();
            state.cordoned = true;
            state.generations.clone()
        } else if let Some(state) = self.instances.get_mut(&key) {
            state.cordoned = false;
            let gens = state.generations.clone();
            if state.generations.is_empty() && !state.draining {
                self.instances.remove(&key);
            }
            gens
        } else {
            Vec::new()
        };

        for &worker_key in &generations {
            self.change_drain(worker_key, |drain| {
                drain.set(DrainSources::CORDON, cordoned);
            });
        }
        generations
    }

    /// Commits a placement assignment onto `key`: reserves ledger capacity, increments inflight
    /// and optional gate counters, and stamps `last_assigned_seq`.
    /// `tier` controls CPU admission; `guaranteed` protects the reservation within that tier. A
    /// guaranteed attempt must fit its whole reservation; any other fits what it is expected to
    /// use, `expected_cpu`.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError`] if `key` lacks sufficient capacity or is missing.
    pub fn commit_assignment(
        &mut self,
        key: WorkerKey,
        reservation: ActionResources,
        tier: PriorityTier,
        guaranteed: bool,
        expected_cpu: u64,
    ) -> Result<(), LedgerError> {
        let seq = self.next_assign_seq;
        let Some(worker) = self.get_mut(key) else {
            return Err(LedgerError::InsufficientCapacity { resource: "worker" });
        };
        let fit_cpu = worker
            .check_cpu_fit(reservation.cpu_millicores, tier, guaranteed, expected_cpu)
            .map_err(|_| LedgerError::InsufficientCapacity {
                resource: "cpu_millicores",
            })?;
        worker
            .ledger
            .try_reserve_with_cpu_fit(reservation, fit_cpu, fit_cpu)?;
        let reserved = &mut worker.cpu_reservations[tier.dispatch_index()];
        reserved.total = reserved.total.saturating_add(reservation.cpu_millicores);
        if guaranteed {
            reserved.protected = reserved
                .protected
                .saturating_add(reservation.cpu_millicores);
        }
        worker.cpu_attempts.push(AttemptCpu {
            assign_seq: seq,
            tier,
            guaranteed,
            reserved: reservation.cpu_millicores,
            expected: expected_cpu,
            measured: None,
            starved: false,
        });
        worker.inflight_attempts = worker.inflight_attempts.saturating_add(1);
        if tier.is_gate() {
            worker.gate_running = worker.gate_running.saturating_add(1);
        }
        worker.last_assigned_seq = seq;
        self.next_assign_seq = self.next_assign_seq.saturating_add(1);
        Ok(())
    }

    /// Updates worker counters and ledger when an attempt reports `Executed` (CPU and memory
    /// released, disk kept until `Completed`).
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError`] if releasing compute capacity underflows.
    pub fn on_attempt_executed(
        &mut self,
        key: WorkerKey,
        reservation: ActionResources,
        tier: PriorityTier,
        guaranteed: bool,
        assign_seq: u64,
    ) -> Result<(), LedgerError> {
        let Some(worker) = self.get_mut(key) else {
            return Err(LedgerError::Underflow { resource: "worker" });
        };
        worker.ledger.release_compute(reservation)?;
        worker.release_cpu(reservation.cpu_millicores, tier, guaranteed, assign_seq);
        if worker.is_single_use() {
            worker.flags.set(WorkerFlags::SINGLE_USE_EXHAUSTED, true);
        }
        self.mark_released(key);
        Ok(())
    }

    /// Releases the disk reservation when a previously `Executed` attempt reports `Completed`.
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError`] if releasing disk underflows.
    pub fn on_attempt_completed(&mut self, key: WorkerKey, disk: Bytes) -> Result<(), LedgerError> {
        let Some(worker) = self.get_mut(key) else {
            return Err(LedgerError::Underflow { resource: "worker" });
        };
        worker.ledger.release_disk(disk)?;
        self.mark_released(key);
        Ok(())
    }

    /// Releases all reservations and inflight counters for an attempt terminated prior to
    /// `Executed` (e.g. `Decline` or worker loss).
    ///
    /// # Errors
    ///
    /// Returns [`LedgerError`] if releasing reservations underflows.
    pub fn on_attempt_aborted(
        &mut self,
        key: WorkerKey,
        reservation: ActionResources,
        tier: PriorityTier,
        guaranteed: bool,
        assign_seq: u64,
    ) -> Result<(), LedgerError> {
        let Some(worker) = self.get_mut(key) else {
            return Err(LedgerError::Underflow { resource: "worker" });
        };
        worker.ledger.release_all(reservation)?;
        worker.release_cpu(reservation.cpu_millicores, tier, guaranteed, assign_seq);
        self.mark_released(key);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use gang_clock::{Tick, Timestamp};
    use gang_types::FleetActionPolicy;
    use gang_types::FleetProperties;
    use gang_types::Isa;
    use gang_types::Resources;

    use super::*;

    fn now(secs: u64) -> Now {
        Now {
            tick: Tick::from_elapsed(Duration::from_secs(secs)),
            wall: Timestamp::from_unix_millis(secs * 1_000),
        }
    }

    fn catalog() -> FleetCatalog {
        let props = FleetProperties::new(
            &FleetName::try_new("build-x86").expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("env"),
            Resources {
                vcpus: 8,
                memory: Bytes::gib(16),
                disk: Bytes::gib(100),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        );
        FleetCatalog::try_new(vec![props]).expect("catalog")
    }

    fn registration(instance: &str, seed: u8, mem_gib: u64) -> WorkerRegistration {
        WorkerRegistration {
            effective_max_inflight: None,
            instance: Arc::new(InstanceId::try_new(instance).expect("instance")),
            instance_type: None,
            fleet: FleetName::try_new("build-x86").expect("fleet"),
            gang_version: "0.3.9".to_owned(),
            properties: BTreeMap::new(),
            capacity: ActionResources {
                cpu_millicores: 16_000,
                memory: Bytes::gib(mem_gib),
                disk: Bytes::gib(100),
            },
            ceilings: ActionResources {
                cpu_millicores: 8_000,
                memory: Bytes::gib(mem_gib),
                disk: Bytes::gib(100),
            },
            max_inflight: None,
            single_use: false,
            environment: Some("host:test".parse().expect("identity")),
            uuid_bytes: [seed; 16],
        }
    }

    #[test]
    fn worker_id_minting_round_trips_instance_prefix() {
        let instance = InstanceId::try_new("i-0abc123").expect("instance");
        let id = mint_worker_id(&instance, [0x42; 16]).expect("worker id");
        assert!(id.as_str().starts_with(&instance.worker_name()));
        assert_eq!(id.instance().as_ref(), Some(&instance));
        assert!(instance.hosts(&id));

        let random = mint_random_worker_id(&instance).expect("random worker id");
        assert!(random.as_str().starts_with(&instance.worker_name()));
        assert_eq!(random.instance().as_ref(), Some(&instance));
        assert_ne!(id, random);
    }

    #[test]
    fn overlapping_generations_dedup_into_one_instance_state() {
        let cat = catalog();
        let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");

        let gen1 = reg
            .register(now(1), "0.3.9", false, registration("i-host1", 1, 16))
            .expect("gen1");
        let gen2 = reg
            .register(now(2), "0.3.9", false, registration("i-host1", 2, 15))
            .expect("gen2");

        assert_eq!(reg.worker_count(), 2);
        assert_eq!(reg.instance_count(), 1);

        let inst = InstanceId::try_new("i-host1").expect("instance");
        let state = reg.instance_state(0, &inst).expect("instance state");
        assert_eq!(state.generations, vec![gen1, gen2]);
        assert_eq!(state.memory_capacity, Some(Bytes::gib(15)));

        // Stale gen1 keepalive cannot overwrite newer gen2 capacity fact, while gen2 can.
        assert_eq!(
            reg.on_keepalive(gen1, now(3), None, Some(Bytes::gib(12))),
            Some(false)
        );
        assert_eq!(
            reg.instance_state(0, &inst).expect("state").memory_capacity,
            Some(Bytes::gib(15))
        );
        assert_eq!(
            reg.on_keepalive(gen2, now(4), None, Some(Bytes::gib(14))),
            Some(false)
        );
        assert_eq!(
            reg.instance_state(0, &inst).expect("state").memory_capacity,
            Some(Bytes::gib(14))
        );
        assert_eq!(
            reg.get(gen1).expect("gen1").ledger.capacity().memory,
            Bytes::gib(14)
        );
        assert_eq!(
            reg.get(gen2).expect("gen2").ledger.capacity().memory,
            Bytes::gib(14)
        );

        // Drain intent applies across both generations and survives disconnect until cleared.
        let inst_arc = Arc::new(inst);
        let affected = reg.set_instance_draining(0, &inst_arc, true);
        assert_eq!(affected, vec![gen1, gen2]);
        assert!(reg.get(gen1).expect("gen1").drain().is_draining());
        assert!(reg.get(gen2).expect("gen2").drain().is_draining());

        reg.disconnect(gen1);
        reg.disconnect(gen2);
        assert_eq!(reg.worker_count(), 0);
        // Persistent drain intent remains until cleared.
        assert_eq!(reg.instance_count(), 1);

        let gen3 = reg
            .register(now(5), "0.3.9", false, registration("i-host1", 3, 15))
            .expect("gen3");
        assert!(reg.get(gen3).expect("gen3").drain().is_draining());
    }

    #[test]
    fn fleet_cpu_sums_reserved_observed_and_physical_capacity() {
        let cat = catalog();
        let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");
        let sampled = reg
            .register(now(1), "0.3.9", false, registration("i-sampled", 1, 16))
            .expect("sampled");
        let unsampled = reg
            .register(now(1), "0.3.9", false, registration("i-unsampled", 2, 16))
            .expect("unsampled");
        let req = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        reg.commit_assignment(
            sampled,
            req,
            PriorityTier::Background,
            false,
            req.cpu_millicores,
        )
        .expect("assign");
        reg.commit_assignment(unsampled, req, PriorityTier::Gate, true, req.cpu_millicores)
            .expect("assign");
        reg.get_mut(sampled).expect("sampled").accept_load(
            WorkerLoadSnapshot {
                observed_cpu_millicores: 1_250,
                non_guaranteed_observed_cpu_millicores: 1_250,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 0,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: Some(HigherTierCpuLoad::new(
                    TierCpuLoad {
                        observed_millicores: 900,
                        saturated: false,
                        elastic_millicores: 0,
                        cpu_psi_percent: None,
                    },
                    TierCpuLoad {
                        observed_millicores: 1_000,
                        saturated: false,
                        elastic_millicores: 0,
                        cpu_psi_percent: None,
                    },
                )),
            },
            None,
        );

        assert_eq!(
            reg.fleet_cpu(0),
            FleetCpu {
                reserved: 4_000,
                observed: 1_250,
                capacity: 32_000,
            },
            "observed is the all-tier pool reading, not a sum of tier readings"
        );
        assert_eq!(reg.fleet_cpu(7), FleetCpu::default());
        reg.disconnect(sampled);
        assert_eq!(
            reg.fleet_cpu(0),
            FleetCpu {
                reserved: 2_000,
                observed: 0,
                capacity: 16_000,
            }
        );
    }

    #[test]
    fn single_use_and_attempt_lifecycle_bookkeeping() {
        let cat = catalog();
        let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut single = registration("i-single", 7, 16);
        single.single_use = true;
        let w = reg
            .register(now(1), "0.3.9", false, single)
            .expect("register");

        let req = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(5),
        };
        assert!(reg.get(w).expect("w").is_available_for_dispatch());
        reg.commit_assignment(w, req, PriorityTier::Gate, true, req.cpu_millicores)
            .expect("assign");
        assert!(!reg.get(w).expect("w").has_inflight_slot());
        assert_eq!(reg.get(w).expect("w").gate_running, 1);

        reg.on_attempt_executed(w, req, PriorityTier::Gate, true, 0)
            .expect("executed");
        assert_eq!(reg.get(w).expect("w").gate_running, 0);
        assert!(reg.get(w).expect("w").is_single_use_exhausted());
        assert!(!reg.get(w).expect("w").is_available_for_dispatch());

        reg.on_attempt_completed(w, req.disk).expect("completed");
        assert_eq!(
            reg.get(w).expect("w").ledger.reserved(),
            ActionResources::default()
        );
    }

    #[test]
    fn fleet_idle_capacity_separates_free_held_and_draining_workers() {
        let cat = catalog();
        let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");
        let w_free_idle = reg
            .register(now(1), "0.3.9", false, registration("i-free-idle", 1, 16))
            .expect("free idle");
        let w_free_busy = reg
            .register(now(1), "0.3.9", false, registration("i-free-busy", 2, 16))
            .expect("free busy");
        let w_held_idle = reg
            .register(now(1), "0.3.9", false, registration("i-held-idle", 3, 16))
            .expect("held idle");
        let w_held_busy = reg
            .register(now(1), "0.3.9", false, registration("i-held-busy", 4, 16))
            .expect("held busy");
        let w_draining = reg
            .register(now(1), "0.3.9", false, registration("i-draining", 5, 16))
            .expect("draining");

        let free_req = ActionResources {
            cpu_millicores: 4_000,
            memory: Bytes::gib(8),
            disk: Bytes::gib(1),
        };
        let held_req = ActionResources {
            cpu_millicores: 6_000,
            memory: Bytes::gib(10),
            disk: Bytes::gib(1),
        };
        reg.commit_assignment(
            w_free_busy,
            free_req,
            PriorityTier::Interactive,
            true,
            free_req.cpu_millicores,
        )
        .expect("assign free busy");
        reg.commit_assignment(
            w_held_busy,
            held_req,
            PriorityTier::Interactive,
            true,
            held_req.cpu_millicores,
        )
        .expect("assign held busy");
        let draining_instance = Arc::new(InstanceId::try_new("i-draining").expect("id"));
        reg.set_instance_draining(0, &draining_instance, true);

        let idle = reg.fleet_idle_capacity(0, |key| key == w_held_idle || key == w_held_busy);
        let worker_mem = reg
            .get(w_free_idle)
            .expect("w")
            .ledger
            .capacity()
            .memory
            .get();

        assert_eq!(
            idle.free,
            IdleSlice {
                idle_workers: 1,
                cpu_millicores: 16_000 + 12_000,
                memory_bytes: worker_mem + (worker_mem - Bytes::gib(8).get()),
            }
        );
        assert_eq!(
            idle.held,
            IdleSlice {
                idle_workers: 1,
                cpu_millicores: 16_000 + 10_000,
                memory_bytes: worker_mem + (worker_mem - Bytes::gib(10).get()),
            }
        );
        assert_eq!(
            idle.draining,
            IdleSlice {
                idle_workers: 1,
                cpu_millicores: 16_000,
                memory_bytes: worker_mem,
            }
        );

        let cpu = reg.fleet_cpu(0);
        assert_eq!(
            cpu.reserved
                + idle.free.cpu_millicores
                + idle.held.cpu_millicores
                + idle.draining.cpu_millicores,
            cpu.capacity,
            "reserved plus partitioned idle CPU must conserve physical fleet capacity"
        );
        assert_eq!(
            reg.fleet_idle_capacity(7, |_| false),
            FleetIdleCapacity::default()
        );
        let _ = w_draining;
    }

    #[test]
    fn background_reclaims_spare_cpu_immediately_when_attempt_ends() {
        let cat = catalog();
        let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");
        let w = reg
            .register(now(1), "0.4.18", false, registration("i-bg", 1, 16))
            .expect("register");
        let big = ActionResources {
            cpu_millicores: 12_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        let load = WorkerLoadSnapshot {
            observed_cpu_millicores: 12_000,
            non_guaranteed_observed_cpu_millicores: 12_000,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            // Deliberately stale zero reclaimable figure from the last sample.
            reclaimable_cpu_millicores: 0,
            sample_seq: 1,
            unattributed_cpu_millicores: 0,
            higher_tier_cpu: None,
        };
        reg.commit_assignment(w, big, PriorityTier::Background, false, 1_000)
            .expect("first");
        let first_seq = reg.get(w).expect("w").last_assigned_seq;
        reg.get_mut(w)
            .expect("w")
            .accept_load(load, Some(&[(first_seq, 1_000, false)]));
        reg.commit_assignment(w, big, PriorityTier::Background, false, 1_000)
            .expect("second");
        let second_seq = reg.get(w).expect("w").last_assigned_seq;
        assert!(reg.get(w).expect("w").ledger.reserved().cpu_millicores > 16_000);
        reg.get_mut(w).expect("w").accept_load(
            WorkerLoadSnapshot {
                sample_seq: 2,
                ..load
            },
            Some(&[(first_seq, 1_000, false), (second_seq, 10_000, false)]),
        );
        // 16_000 - headroom(2_400) - used(11_000) = 2_600.
        assert_eq!(
            reg.get(w)
                .expect("w")
                .effective_cpu_free(PriorityTier::Background),
            2_600
        );
        // Ending the 10_000 mc attempt frees its share immediately despite reclaimable == 0.
        reg.on_attempt_executed(w, big, PriorityTier::Background, false, second_seq)
            .expect("executed");
        assert_eq!(
            reg.get(w)
                .expect("w")
                .effective_cpu_free(PriorityTier::Background),
            12_600
        );
    }

    #[test]
    fn legacy_worker_without_attempt_cpu_reclaims_lower_tier_elastic_for_gate() {
        let cat = catalog();
        let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");
        let w = reg
            .register(now(1), "0.4.17", false, registration("i-legacy", 1, 16))
            .expect("register");
        let whole = ActionResources {
            cpu_millicores: 16_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        reg.commit_assignment(w, whole, PriorityTier::Background, false, 16_000)
            .expect("background fills host");
        reg.get_mut(w).expect("w").accept_load(
            WorkerLoadSnapshot {
                observed_cpu_millicores: 16_000,
                non_guaranteed_observed_cpu_millicores: 16_000,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 13_600,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: Some(HigherTierCpuLoad::new(
                    TierCpuLoad {
                        observed_millicores: 0,
                        saturated: false,
                        elastic_millicores: 0,
                        cpu_psi_percent: None,
                    },
                    TierCpuLoad {
                        observed_millicores: 0,
                        saturated: false,
                        elastic_millicores: 0,
                        cpu_psi_percent: None,
                    },
                )),
            },
            None,
        );
        // Gate ignores the lower-tier elastic attempt so it can still reclaim CPU.
        assert_eq!(
            reg.get(w)
                .expect("w")
                .effective_cpu_free(PriorityTier::Gate),
            16_000
        );
        assert!(
            reg.commit_assignment(w, whole, PriorityTier::Gate, true, 16_000)
                .is_ok()
        );
    }

    #[test]
    fn used_cpu_saturates_on_extreme_attempt_reports() {
        let cat = catalog();
        let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");
        let w = reg
            .register(now(1), "0.4.18", false, registration("i-sat", 1, 16))
            .expect("register");
        let req = ActionResources {
            cpu_millicores: 1_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        reg.commit_assignment(w, req, PriorityTier::Background, false, 1_000)
            .expect("first");
        let first = reg.get(w).expect("w").last_assigned_seq;
        reg.commit_assignment(w, req, PriorityTier::Background, false, 1_000)
            .expect("second");
        let second = reg.get(w).expect("w").last_assigned_seq;
        let huge = u64::MAX / 2 + 1;
        reg.get_mut(w).expect("w").accept_load(
            WorkerLoadSnapshot {
                observed_cpu_millicores: 0,
                non_guaranteed_observed_cpu_millicores: 0,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 0,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            Some(&[(first, huge, false), (second, huge, false)]),
        );
        assert_eq!(
            reg.get(w)
                .expect("w")
                .used_cpu_millicores(PriorityTier::Background),
            Some(u64::MAX)
        );
    }

    #[test]
    fn max_reclaimed_cpu_ratio_checks_full_reservation_not_expected_cpu() {
        let cat = catalog();
        let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");
        reg.set_cpu_tuning(gang_config::CpuTuning {
            max_reclaimed_cpu_ratio: std::num::NonZeroU32::MIN.saturating_add(1),
            ..gang_config::CpuTuning::default()
        });
        let w = reg
            .register(now(1), "0.4.18", false, registration("i-cap", 1, 16))
            .expect("register");
        let first = ActionResources {
            cpu_millicores: 16_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        reg.commit_assignment(w, first, PriorityTier::Background, false, 1_000)
            .expect("first");
        let first_seq = reg.get(w).expect("w").last_assigned_seq;
        reg.get_mut(w).expect("w").accept_load(
            WorkerLoadSnapshot {
                observed_cpu_millicores: 1_000,
                non_guaranteed_observed_cpu_millicores: 1_000,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 12_600,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            Some(&[(first_seq, 1_000, false)]),
        );
        let second = ActionResources {
            cpu_millicores: 12_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        reg.commit_assignment(w, second, PriorityTier::Background, false, 1_000)
            .expect("second fits within 32_000 ceiling (28_000)");
        let second_seq = reg.get(w).expect("w").last_assigned_seq;
        reg.get_mut(w).expect("w").accept_load(
            WorkerLoadSnapshot {
                observed_cpu_millicores: 2_000,
                non_guaranteed_observed_cpu_millicores: 2_000,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 11_600,
                sample_seq: 2,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            Some(&[(first_seq, 1_000, false), (second_seq, 1_000, false)]),
        );
        // Reserved is 28_000, ceiling is 2 * 16_000 = 32_000.
        // A 5_000 mc reservation expecting 1_000 mc fits expected (29_000 <= 32_000)
        // but violates ceiling on full reservation (33_000 > 32_000).
        let candidate = ActionResources {
            cpu_millicores: 5_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        assert!(
            reg.get(w)
                .expect("w")
                .check_cpu_fit(
                    candidate.cpu_millicores,
                    PriorityTier::Background,
                    false,
                    1_000
                )
                .is_err()
        );
        assert!(
            reg.commit_assignment(w, candidate, PriorityTier::Background, false, 1_000)
                .is_err()
        );
        // A 4_000 mc reservation expecting 1_000 mc hits the ceiling exactly (32_000).
        let exact = ActionResources {
            cpu_millicores: 4_000,
            ..candidate
        };
        assert!(
            reg.commit_assignment(w, exact, PriorityTier::Background, false, 1_000)
                .is_ok()
        );
    }

    #[test]
    fn sampled_workers_fill_physical_cores_with_guaranteed_work() {
        for cores in [2_u64, 8_u64] {
            let cat = catalog();
            let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");
            let mut spec = registration("i-fill", 1, 16);
            spec.capacity.cpu_millicores = cores * 1_000;
            spec.ceilings.cpu_millicores = cores * 1_000;
            let w = reg
                .register(now(1), "0.4.18", false, spec)
                .expect("register");
            let one_core = ActionResources {
                cpu_millicores: 1_000,
                memory: Bytes::gib(1),
                disk: Bytes::gib(1),
            };
            let mut measured = Vec::new();
            for seq in 1..cores {
                reg.commit_assignment(w, one_core, PriorityTier::Gate, true, 1_000)
                    .expect("guaranteed fits");
                let assign_seq = reg.get(w).expect("w").last_assigned_seq;
                measured.push((assign_seq, 1_000, false));
                reg.get_mut(w).expect("w").accept_load(
                    WorkerLoadSnapshot {
                        observed_cpu_millicores: seq * 1_000,
                        non_guaranteed_observed_cpu_millicores: 0,
                        cpu_psi_percent: 0,
                        cpu_saturated: false,
                        reclaimable_cpu_millicores: 0,
                        sample_seq: seq,
                        unattributed_cpu_millicores: 0,
                        higher_tier_cpu: None,
                    },
                    Some(&measured),
                );
            }
            // The last physical core must remain available without subtracting headroom.
            assert_eq!(
                reg.get(w)
                    .expect("w")
                    .effective_cpu_free(PriorityTier::Gate),
                1_000
            );
            assert!(
                reg.commit_assignment(w, one_core, PriorityTier::Gate, true, 1_000)
                    .is_ok()
            );
        }
    }

    #[test]
    fn elastic_overcommit_cannot_bypass_headroom_via_base_free() {
        let cat = catalog();
        let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");
        let w = reg
            .register(now(1), "0.4.18", false, registration("i-elastic", 1, 16))
            .expect("register");
        let busy = ActionResources {
            cpu_millicores: 14_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        reg.commit_assignment(w, busy, PriorityTier::Gate, true, 14_000)
            .expect("guaranteed");
        let assign_seq = reg.get(w).expect("w").last_assigned_seq;
        reg.get_mut(w).expect("w").accept_load(
            WorkerLoadSnapshot {
                observed_cpu_millicores: 14_000,
                non_guaranteed_observed_cpu_millicores: 0,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 0,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            Some(&[(assign_seq, 14_000, false)]),
        );
        // base_free == 2_000, headroom == 2_400 so spare == 0.
        // An elastic attempt with expected (1_000) < base_free (2_000) < reservation (3_000)
        // would overcommit physical capacity and must NOT bypass headroom.
        assert_eq!(
            reg.get(w)
                .expect("w")
                .effective_cpu_free(PriorityTier::Background),
            2_000
        );
        let elastic = ActionResources {
            cpu_millicores: 3_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        assert!(
            reg.get(w)
                .expect("w")
                .check_cpu_fit(
                    elastic.cpu_millicores,
                    PriorityTier::Background,
                    false,
                    1_000
                )
                .is_err()
        );
        assert!(
            reg.commit_assignment(w, elastic, PriorityTier::Background, false, 1_000)
                .is_err()
        );
    }

    #[test]
    fn empty_sampled_worker_rejects_reservation_above_physical() {
        let cat = catalog();
        let mut reg = WorkerRegistry::from_catalog(&cat).expect("registry");
        let w = reg
            .register(now(1), "0.4.18", false, registration("i-empty", 1, 16))
            .expect("register");
        reg.get_mut(w).expect("w").accept_load(
            WorkerLoadSnapshot {
                observed_cpu_millicores: 0,
                non_guaranteed_observed_cpu_millicores: 0,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 0,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            Some(&[]),
        );
        let worker = reg.get(w).expect("w");
        assert_eq!(worker.inflight_attempts, 0);
        assert!(worker.live_load.is_some());
        let oversized = ActionResources {
            cpu_millicores: 20_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        assert_eq!(
            worker.check_cpu_fit(
                oversized.cpu_millicores,
                PriorityTier::Background,
                false,
                4_000,
            ),
            Err(oversized.cpu_millicores)
        );
        assert!(
            reg.commit_assignment(w, oversized, PriorityTier::Background, false, 4_000)
                .is_err()
        );
    }
}
