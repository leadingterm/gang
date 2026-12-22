//! Deterministic seeded discrete-event simulator for [`gang_scheduler::Scheduler`] (`WP A12`).
//!
//! Drives the pure scheduler state machine through randomized multi-fleet soak workloads and
//! targeted adversarial scenarios, asserting structural invariants after every single step:
//!
//! - Exact worker ledger conservation (`Offered`/`Running` hold CPU + memory + disk; `Executed`
//!   holds disk only) and capacity bounds.
//! - Zero leaked or orphaned operations, attempts, queue entries, or deduplication pointers.
//! - Terminal-exactly-once semantics and bounded retry/escalation budgets.
//! - Strict priority queue ordering, `QoS` `CpuWeight` mapping (`1000`/`100`/`20`), `AuditGateTier`
//!   emission, and dedup promotion preserving `seq` while never lowering priority.
//! - Exact distributed placement (highest-preference fleet, lowest reserved CPU fraction via
//!   integer cross-product, fewest gate attempts, LRU, `WorkerId`).
//! - Snapshot and action-listing projection parity across bounded and unbounded limits.
//! - Monotonic timer wakeups (`next_deadline()` never in the past after `on_timer`), quiescence /
//!   liveness convergence, cooperative `hand_off` / `Rehome`, and term-boundary `Learned`
//!   persistence.

#![expect(
    dead_code,
    reason = "every test target compiles the whole harness and each uses a different part of it"
)]

mod incremental;

use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use incremental::Incremental;

use gang_clock::{Tick, Timestamp};
use gang_config::{ActionsConfig, ScalingConfig, WholeKib};
use gang_scheduler::{
    AdmissionRequest, AttemptKey, AttemptPhase, AttemptUsage, Census, CompletionStatus,
    DeclineReason, Effect, Effects, ExecuteError, HeadroomEvents, KillCause, Learned, Now,
    OldestQueued, Operation, OperationKey, OperationStage, OperationUpdate, PriorityTier, QueueKey,
    RegisterError, Scheduler, SchedulerPolicy, Termination, Worker, WorkerCompleted, WorkerEvent,
    WorkerExecuted, WorkerFailure, WorkerFailureCode, WorkerKey, WorkerRegistration,
    candidate_fleets, cmp_reserved_cpu_fraction, select_worker_for_operation,
    weight_for_reservation,
};
use gang_spi::{
    ActionsView, KillReason, ListingLimits, ObservedCapacity, ReplacementReason, SchedulerSnapshot,
};
use gang_types::{
    ActionEnvironment, ActionResources, AttemptId, BuildId, Bytes, Capability, CpuWeight, Digest,
    FleetActionPolicy, FleetCatalog, FleetName, FleetProperties, FleetSet, InstanceId,
    InstanceType, Isa, Mnemonic, NonZeroBytes, OperationName, Resources, SourceId, TargetLabel,
    WorkerId, property,
};

pub(crate) const CURRENT_VERSION: &str = "0.3.9";
pub(crate) const STALE_VERSION: &str = "0.3.8";
pub(crate) const INITIAL_WALL_MS: u64 = 1_700_000_000_000;

/// Deterministic `Xoshiro256**` PRNG seeded via `SplitMix64` (zero external RNG dependencies).
#[derive(Debug, Clone)]
pub(crate) struct Rng {
    pub(crate) state: [u64; 4],
}

impl Rng {
    pub(crate) fn from_seed(seed: u64) -> Self {
        let mut sm = seed;
        let mut splitmix = || {
            sm = sm.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = sm;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        Self {
            state: [splitmix(), splitmix(), splitmix(), splitmix()],
        }
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        let result = self.state[1].wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = self.state[1] << 17;
        self.state[2] ^= self.state[0];
        self.state[3] ^= self.state[1];
        self.state[1] ^= self.state[2];
        self.state[0] ^= self.state[3];
        self.state[2] ^= t;
        self.state[3] = self.state[3].rotate_left(45);
        result
    }

    pub(crate) fn range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        let bound = u64::try_from(upper).expect("usize fits u64");
        usize::try_from(self.next_u64() % bound).expect("remainder fits usize")
    }

    pub(crate) fn range_u64(&mut self, low: u64, high_inclusive: u64) -> u64 {
        if high_inclusive <= low {
            return low;
        }
        let span = high_inclusive - low + 1;
        low + (self.next_u64() % span)
    }

    pub(crate) fn chance(&mut self, numerator: u64, denominator: u64) -> bool {
        self.next_u64() % denominator < numerator
    }

    pub(crate) fn uuid_bytes(&mut self) -> [u8; 16] {
        let hi = self.next_u64().to_be_bytes();
        let lo = self.next_u64().to_be_bytes();
        let mut out = [0_u8; 16];
        out[..8].copy_from_slice(&hi);
        out[8..].copy_from_slice(&lo);
        out
    }
}

pub(crate) fn multi_fleet_catalog() -> FleetCatalog {
    let make_fleet = |name: &str,
                      types: [&str; 2],
                      vcpus: u32,
                      mem_gib: u64,
                      disk_gib: u64,
                      mem_policy_cap_gib: Option<u64>,
                      network: bool| {
        let mut actions = FleetActionPolicy::default();
        actions.resources.memory = mem_policy_cap_gib.map(NonZeroBytes::gib);
        if network {
            actions.grants.insert(Capability::Network);
        }
        let mut properties = FleetProperties::new(
            &FleetName::try_new(name).expect("valid fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:sim".parse().expect("valid env"),
            Resources {
                vcpus,
                memory: Bytes::gib(mem_gib),
                disk: Bytes::gib(disk_gib),
            },
            &actions,
            std::iter::empty(),
        );
        properties.set_instance_types(
            types
                .iter()
                .map(|name| InstanceType::try_new(*name).expect("instance type"))
                .collect(),
        );
        properties
    };

    FleetCatalog::try_new(vec![
        make_fleet("small", ["s1.large", "s2.large"], 4, 8, 40, None, false),
        make_fleet(
            "medium",
            ["m1.large", "m2.large"],
            8,
            16,
            80,
            Some(12),
            false,
        ),
        make_fleet(
            "large-net",
            ["l1.large", "l2.large"],
            16,
            32,
            160,
            None,
            true,
        ),
    ])
    .expect("valid catalog")
}

pub(crate) fn sim_policy(seed: u64) -> SchedulerPolicy {
    let mut actions = ActionsConfig::default();
    actions.cold_start.cpu_millicores = NonZeroU32::new(2_000).expect("nonzero");
    actions.cold_start.memory = WholeKib::from_units(2 * 1024 * 1024);
    actions.cold_start.disk = WholeKib::from_units(4 * 1024 * 1024);
    actions.max_job_retries = NonZeroU32::new(2).expect("nonzero");
    actions.max_worker_loss_retries = NonZeroU32::new(2).expect("nonzero");
    actions.memory.max_steps = NonZeroU32::new(3).expect("nonzero");
    actions.disk.max_steps = NonZeroU32::new(3).expect("nonzero");
    SchedulerPolicy {
        actions,
        scaling: ScalingConfig::default(),
        expected_gang_version: CURRENT_VERSION.to_owned(),
        dispatch_ack_timeout: Duration::from_secs(5),
        dispatch_scan_limit: 64,
        worker_timeout: Duration::from_secs(15),
        client_action_timeout: Duration::from_secs(12),
        attempt_budget: Duration::from_secs(25),
        completion_timeout: Duration::from_secs(20),
        attempt_seed: seed,
    }
}

#[derive(Debug, Clone)]
pub(crate) struct DedupTemplate {
    pub(crate) action_digest: Digest,
    pub(crate) command_digest: String,
    pub(crate) platform_properties: BTreeMap<String, String>,
    pub(crate) target: Option<TargetLabel>,
    pub(crate) mnemonic: Option<Mnemonic>,
}

#[derive(Debug, Clone)]
pub(crate) struct WorkerPreState {
    pub(crate) id: WorkerId,
    pub(crate) fleet: usize,
    pub(crate) available: bool,
    pub(crate) free: ActionResources,
    pub(crate) reserved_cpu: u64,
    pub(crate) capacity_cpu: u64,
    pub(crate) gate_running: u32,
    pub(crate) last_assigned_seq: u64,
    pub(crate) held_head: Option<QueueKey>,
    pub(crate) environment: Option<ActionEnvironment>,
}

#[derive(Debug, Default)]
pub(crate) struct SimMetrics {
    pub(crate) executes: usize,
    pub(crate) dedups: usize,
    pub(crate) assigns: usize,
    pub(crate) accepts: usize,
    pub(crate) declines_disk: usize,
    pub(crate) declines_draining: usize,
    pub(crate) executed_ok: usize,
    pub(crate) executed_kills: usize,
    pub(crate) executed_stops: usize,
    pub(crate) completed_ok: usize,
    pub(crate) completed_fail: usize,
    pub(crate) cancels: usize,
    pub(crate) worker_losses: usize,
    pub(crate) timer_sweeps: usize,
    pub(crate) cordons: usize,
    pub(crate) replacements: usize,
    pub(crate) retain_drains: usize,
    pub(crate) backward_wall_jumps: usize,
    pub(crate) capacity_refits: usize,
    pub(crate) pinned_admits: usize,
}

impl SimMetrics {
    pub(crate) fn accumulate(&mut self, other: &Self) {
        self.executes += other.executes;
        self.dedups += other.dedups;
        self.assigns += other.assigns;
        self.accepts += other.accepts;
        self.declines_disk += other.declines_disk;
        self.declines_draining += other.declines_draining;
        self.executed_ok += other.executed_ok;
        self.executed_kills += other.executed_kills;
        self.executed_stops += other.executed_stops;
        self.completed_ok += other.completed_ok;
        self.completed_fail += other.completed_fail;
        self.cancels += other.cancels;
        self.worker_losses += other.worker_losses;
        self.timer_sweeps += other.timer_sweeps;
        self.cordons += other.cordons;
        self.replacements += other.replacements;
        self.retain_drains += other.retain_drains;
        self.backward_wall_jumps += other.backward_wall_jumps;
        self.capacity_refits += other.capacity_refits;
        self.pinned_admits += other.pinned_admits;
    }
}

pub(crate) struct Sim {
    pub(crate) seed: u64,
    pub(crate) step: usize,
    pub(crate) rng: Rng,
    pub(crate) catalog: FleetCatalog,
    pub(crate) scheduler: Scheduler,
    pub(crate) inc: Incremental,
    pub(crate) tick_ms: u64,
    pub(crate) wall_ms: u64,
    pub(crate) effects: Effects,
    pub(crate) snap: SchedulerSnapshot,
    pub(crate) view: ActionsView,
    pub(crate) pre_workers: HashMap<WorkerKey, WorkerPreState>,
    pub(crate) expected_queued: Vec<QueueKey>,
    pub(crate) next_op_seq: u64,
    pub(crate) next_inst_seq: u64,
    pub(crate) admitted_ops: Vec<OperationKey>,
    pub(crate) admitted_set: HashSet<OperationKey>,
    pub(crate) op_initial_seq: HashMap<OperationKey, u64>,
    pub(crate) op_max_priority: HashMap<OperationKey, i32>,
    pub(crate) terminal_events: HashMap<OperationKey, OperationUpdate>,
    pub(crate) worker_lowered_mem: HashSet<WorkerKey>,
    pub(crate) dedup_pool: Vec<DedupTemplate>,
    pub(crate) instances: Vec<(usize, Arc<InstanceId>)>,
    pub(crate) metrics: SimMetrics,
    pub(crate) headroom: [HeadroomEvents; PriorityTier::DISPATCH_ORDER.len()],
    pub(crate) step_releases: [u64; PriorityTier::DISPATCH_ORDER.len()],
    pub(crate) fleet_worker_cap: usize,
    /// Observed declared `(fleet, instance type)` pairs, which must outlive their workers.
    pub(crate) declared_observed: BTreeSet<(usize, String)>,
    pub(crate) observed_rows: Vec<ObservedCapacity>,
    /// Each fleet's usable memory and whether an observation sets it, at the last check.
    pub(crate) fleet_memory: Vec<(u64, bool)>,
    /// Whether registrations report instance types, varied usable memory and a mix of rootfs
    /// identities, and requests pin rootfs identities.
    pub(crate) vary_capacity: bool,
    /// Whether the mid-soak rollout to `host:next` has begun.
    pub(crate) rolled_out: bool,
    pub(crate) liveness: Option<Liveness>,
    /// Kills the fake workers have been told of and have not yet acknowledged, in arrival order.
    pub(crate) pending_kills: Vec<PendingKill>,
    /// Workers that never act on a `Kill`: a fault a scenario injects with
    /// [`Self::silence_worker`], where the real worker always acknowledges.
    pub(crate) silent_workers: HashSet<WorkerKey>,
    /// What the fake workers reported through [`Self::report`], in order, by attempt.
    pub(crate) outbox: Vec<(AttemptId, WorkerEvent)>,
}

/// A `Kill` a fake worker has received and will acknowledge at `due_ms`.
pub(crate) struct PendingKill {
    pub(crate) due_ms: u64,
    pub(crate) worker: WorkerKey,
    pub(crate) attempt_id: AttemptId,
    pub(crate) reason: KillReason,
}

/// How long a fake worker takes to stop an attempt it was told to kill. A real worker stops the
/// action within `actions.kill_grace` (`SIGTERM`, then `cgroup.kill`), so the acknowledgement
/// is due well inside the cleanup grace the scheduler allows it.
pub(crate) const KILL_ACK_MS: u64 = 1_000;

/// A queued action that fits a worker with room, watched until it is placed: however many
/// blocked actions are queued ahead of it, a fleet scan reaches it within `bound` scans.
pub(crate) struct Liveness {
    pub(crate) operation: OperationKey,
    pub(crate) placeable_scans: usize,
    pub(crate) bound: usize,
}

impl Sim {
    pub(crate) fn new(seed: u64, catalog: FleetCatalog, policy: SchedulerPolicy) -> Self {
        let learned =
            Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("valid learned");
        Self::with_learned(seed, catalog, policy, learned)
    }

    pub(crate) fn with_learned(
        seed: u64,
        catalog: FleetCatalog,
        policy: SchedulerPolicy,
        learned: Learned,
    ) -> Self {
        let scheduler = Scheduler::new(policy, &catalog, learned).expect("valid scheduler");
        let mut instances = Vec::new();
        for fleet_idx in 0..catalog.len() {
            for slot in 0..3 {
                let id = InstanceId::try_new(format!("i-f{fleet_idx}-{slot}"))
                    .expect("valid instance id");
                instances.push((fleet_idx, Arc::new(id)));
            }
        }
        let inc = Incremental::new(&scheduler, catalog.len());
        Self {
            seed,
            step: 0,
            rng: Rng::from_seed(seed),
            catalog,
            scheduler,
            inc,
            tick_ms: 1_000,
            wall_ms: INITIAL_WALL_MS,
            effects: Effects::with_capacity(64),
            snap: SchedulerSnapshot::default(),
            view: ActionsView::default(),
            pre_workers: HashMap::with_capacity(16),
            expected_queued: Vec::with_capacity(64),
            next_op_seq: 1,
            next_inst_seq: 100,
            admitted_ops: Vec::new(),
            admitted_set: HashSet::new(),
            op_initial_seq: HashMap::new(),
            op_max_priority: HashMap::new(),
            terminal_events: HashMap::new(),
            worker_lowered_mem: HashSet::new(),
            dedup_pool: Vec::new(),
            instances,
            metrics: SimMetrics::default(),
            headroom: [HeadroomEvents::default(); PriorityTier::DISPATCH_ORDER.len()],
            step_releases: [0; PriorityTier::DISPATCH_ORDER.len()],
            fleet_worker_cap: usize::MAX,
            declared_observed: BTreeSet::new(),
            observed_rows: Vec::new(),
            fleet_memory: Vec::new(),
            vary_capacity: false,
            rolled_out: false,
            liveness: None,
            pending_kills: Vec::new(),
            silent_workers: HashSet::new(),
            outbox: Vec::new(),
        }
    }

    pub(crate) fn now(&self) -> Now {
        Now {
            tick: Tick::from_elapsed(Duration::from_millis(self.tick_ms)),
            wall: Timestamp::from_unix_millis(self.wall_ms),
        }
    }

    pub(crate) fn advance_clock(&mut self, delta_ms: u64, allow_backward_wall: bool) {
        self.tick_ms = self.tick_ms.saturating_add(delta_ms);
        if allow_backward_wall && self.rng.chance(1, 14) {
            let jump_back_ms = self.rng.range_u64(1_000, 30_000);
            self.wall_ms = self.wall_ms.saturating_sub(jump_back_ms).max(60_000);
            self.metrics.backward_wall_jumps += 1;
        } else {
            self.wall_ms = self.wall_ms.saturating_add(delta_ms);
        }
    }

    pub(crate) fn fleet_name(&self, fleet_idx: usize) -> FleetName {
        FleetName::try_new(self.catalog.fleets()[fleet_idx].name()).expect("valid fleet name")
    }

    pub(crate) fn capture_pre_workers(&mut self) {
        self.drain_headroom_events();
        self.pre_workers.clear();
        for (key, worker) in self.scheduler.workers().workers_sorted() {
            self.pre_workers.insert(
                key,
                WorkerPreState {
                    id: worker.id.clone(),
                    fleet: worker.fleet,
                    available: worker.is_available_for_dispatch(),
                    free: worker.ledger.free(),
                    reserved_cpu: worker.ledger.reserved().cpu_millicores,
                    capacity_cpu: worker.ledger.capacity().cpu_millicores,
                    gate_running: worker.gate_running,
                    last_assigned_seq: worker.last_assigned_seq,
                    held_head: self
                        .scheduler
                        .queue()
                        .headrooms(worker.fleet)
                        .find_map(|(head, held)| (held == key).then_some(head)),
                    environment: worker.environment().cloned(),
                },
            );
        }
    }

    /// Folds the scheduler's headroom counters into the run totals and returns, per tier, the
    /// holds released since the last drain for a reason that frees their worker.
    pub(crate) fn drain_headroom_events(&mut self) -> [u64; PriorityTier::DISPATCH_ORDER.len()] {
        let mut released = [0; PriorityTier::DISPATCH_ORDER.len()];
        for (tier, events) in self.scheduler.take_headroom_events() {
            let index = tier.dispatch_index();
            let total = &mut self.headroom[index];
            total.started += events.started;
            total.dispatched += events.dispatched;
            total.removed += events.removed;
            total.ineligible += events.ineligible;
            total.capacity += events.capacity;
            total.displaced += events.displaced;
            total.repinned += events.repinned;
            total.compressed += events.compressed;
            // A dispatched head leaves the queue, which judges its hold on its own; a moved
            // hold keeps its head.
            released[index] =
                events.removed + events.ineligible + events.capacity + events.displaced;
        }
        released
    }

    pub(crate) fn make_worker_reg(
        &mut self,
        fleet_idx: usize,
        instance: Arc<InstanceId>,
        stale: bool,
        single_use: bool,
        max_inflight: Option<NonZeroU32>,
    ) -> WorkerRegistration {
        let props = &self.catalog.fleets()[fleet_idx];
        let phys_vcpus = props.capacity(property::CPU_COUNT).unwrap_or(4);
        let cap_cpu = phys_vcpus * property::MILLICORES_PER_CORE;
        let estimate_kb = props
            .capacity(property::MEMORY_KB)
            .unwrap_or(8 * 1024 * 1024);
        // With varied capacity, workers report a declared type, an undeclared one or none,
        // and usable memory a few percent under the estimate, so capacity changes refit
        // queued actions.
        let declared = props.instance_types();
        let (instance_type, cap_mem) = if self.vary_capacity && !declared.is_empty() {
            let instance_type = match self.rng.range(8) {
                0 => None,
                1 => Some(InstanceType::try_new("zz.large").expect("instance type")),
                _ => Some(declared[self.rng.range(declared.len())].clone()),
            };
            let percent = self.rng.range_u64(90, 100);
            (
                instance_type.map(Arc::new),
                Bytes::kib(estimate_kb * percent / 100),
            )
        } else {
            (None, Bytes::kib(estimate_kb))
        };
        let cap_disk = Bytes::kib(
            props
                .capacity(property::DISK_KB)
                .unwrap_or(40 * 1024 * 1024),
        );
        let ceil_cpu = props.limit(property::CPU_MILLICORES).unwrap_or(cap_cpu);
        let ceil_mem = Bytes::kib(
            props
                .limit(property::MEMORY_KB)
                .unwrap_or(cap_mem.get() / 1024),
        );
        let ceil_disk = Bytes::kib(
            props
                .limit(property::DISK_KB)
                .unwrap_or(cap_disk.get() / 1024),
        );

        WorkerRegistration {
            effective_max_inflight: None,
            instance,
            instance_type,
            fleet: self.fleet_name(fleet_idx),
            gang_version: if stale {
                STALE_VERSION.to_owned()
            } else {
                CURRENT_VERSION.to_owned()
            },
            properties: BTreeMap::new(),
            capacity: ActionResources {
                cpu_millicores: cap_cpu,
                memory: cap_mem,
                disk: cap_disk,
            },
            ceilings: ActionResources {
                cpu_millicores: ceil_cpu,
                memory: ceil_mem,
                disk: ceil_disk,
            },
            max_inflight,
            single_use,
            environment: Some(self.worker_rootfs()),
            uuid_bytes: self.rng.uuid_bytes(),
        }
    }

    /// The rootfs a new worker reports: the fleets' configured `host:sim`, or with varied
    /// capacity also a lingering `host:old`, and `host:next` once the rollout has begun.
    pub(crate) fn worker_rootfs(&mut self) -> ActionEnvironment {
        let identity = match (self.vary_capacity, self.rolled_out, self.rng.range(4)) {
            (true, false, 0) | (true, true, 1) => "host:old",
            (true, true, 2 | 3) => "host:next",
            _ => "host:sim",
        };
        identity.parse().expect("valid env")
    }

    /// The rootfs a request pins, if any: one in three with varied capacity, sometimes to an
    /// identity no fleet serves any more, which admission refuses.
    pub(crate) fn request_pin(&mut self) -> &'static str {
        if !self.vary_capacity {
            return "host:sim";
        }
        match (self.rolled_out, self.rng.range(4)) {
            (_, 0) => "host:old",
            (true, 1 | 2) => "host:next",
            _ => "host:sim",
        }
    }

    pub(crate) fn register_new_worker(
        &mut self,
        fleet_idx: usize,
        instance: Arc<InstanceId>,
        stale: bool,
        single_use: bool,
        max_inflight: Option<NonZeroU32>,
    ) -> Result<WorkerKey, RegisterError> {
        let reg = self.make_worker_reg(fleet_idx, instance, stale, single_use, max_inflight);
        self.register_worker(reg)
    }

    pub(crate) fn register_worker(
        &mut self,
        reg: WorkerRegistration,
    ) -> Result<WorkerKey, RegisterError> {
        self.capture_pre_workers();
        let now = self.now();
        self.effects.clear();
        let res = self.scheduler.register(now, reg, &mut self.effects);
        if let Ok(worker) = res {
            self.inc.dirty.workers.insert(worker);
        }
        self.verify_effects("register", false);
        self.check_invariants("register");
        res
    }

    pub(crate) fn random_priority(&mut self) -> i32 {
        match self.rng.range(6) {
            0 => -25,
            1 => 0,
            2 => 99,
            3 => 100,
            4 => 199,
            _ => 200 + i32::try_from(self.rng.range(101)).expect("fits i32"),
        }
    }

    pub(crate) fn next_op_name(&mut self) -> OperationName {
        let seq = self.next_op_seq;
        self.next_op_seq += 1;
        OperationName::try_new(format!("operations/s{}-op{seq}", self.seed)).expect("valid op name")
    }

    pub(crate) fn build_random_request(&mut self) -> AdmissionRequest {
        let use_dedup = !self.dedup_pool.is_empty() && self.rng.chance(3, 10);
        let priority = self.random_priority();
        let source = match self.rng.range(4) {
            0 => SourceId::from_identity_str("local:alice"),
            1 => SourceId::from_identity_str("local:bob"),
            2 => SourceId::from_identity_str("ci:gate"),
            _ => None,
        };
        let initial_watchers = u32::from(self.rng.chance(8, 10));
        let name = self.next_op_name();
        let build = Some("12rsfjsg79g6h7f3".parse::<BuildId>().expect("build"));

        if use_dedup {
            let idx = self.rng.range(self.dedup_pool.len());
            let tpl = self.dedup_pool[idx].clone();
            return AdmissionRequest {
                name,
                action_digest: tpl.action_digest,
                command_digest: tpl.command_digest,
                platform_properties: tpl.platform_properties,
                skip_cache_lookup: false,
                do_not_cache: false,
                source,
                build,
                target: tpl.target,
                mnemonic: tpl.mnemonic,
                priority,
                initial_watchers,
            };
        }

        let mut props = BTreeMap::new();
        props.insert(property::ISA.to_owned(), "x86-64".to_owned());
        if self.rng.chance(1, 5) {
            props.insert(property::NETWORK.to_owned(), "requested".to_owned());
        }
        if self.rng.chance(1, 4) {
            let mem_kib = match self.rng.range(3) {
                0 => 1024 * 1024,
                1 => 6 * 1024 * 1024,
                _ => 14 * 1024 * 1024,
            };
            props.insert(property::MEMORY_KB.to_owned(), mem_kib.to_string());
        }
        if self.rng.chance(1, 5) {
            props.insert(property::CPU_COUNT.to_owned(), "2".to_owned());
        }
        let pin = self.request_pin();
        props.insert(property::ACTION_ENVIRONMENT.to_owned(), pin.to_owned());

        let target_id = self.rng.range(6);
        let target =
            Some(TargetLabel::try_new(format!("//pkg/m{target_id}:target")).expect("valid target"));
        let mnemonics = ["Rustc", "CppCompile", "Link", "TestRunner"];
        let mnemonic = Some(
            Mnemonic::try_new(mnemonics[self.rng.range(mnemonics.len())]).expect("valid mnemonic"),
        );

        let digest_seed = format!("seed-{}-op-{}", self.seed, self.next_op_seq);
        let action_digest = Digest::from_bytes(digest_seed.as_bytes());
        let command_digest = format!("cmd-{target_id}");
        let skip_cache_lookup = self.rng.chance(1, 8);

        if !skip_cache_lookup {
            if self.dedup_pool.len() >= 12 {
                let victim = self.rng.range(self.dedup_pool.len());
                self.dedup_pool.swap_remove(victim);
            }
            self.dedup_pool.push(DedupTemplate {
                action_digest,
                command_digest: command_digest.clone(),
                platform_properties: props.clone(),
                target: target.clone(),
                mnemonic: mnemonic.clone(),
            });
        }

        AdmissionRequest {
            name,
            action_digest,
            command_digest,
            platform_properties: props,
            skip_cache_lookup,
            do_not_cache: self.rng.chance(1, 6),
            source,
            build,
            target,
            mnemonic,
            priority,
            initial_watchers,
        }
    }

    pub(crate) fn execute_request(
        &mut self,
        req: AdmissionRequest,
    ) -> Result<OperationKey, ExecuteError> {
        self.capture_pre_workers();
        let req_priority = req.priority;
        let req_source = req.source;
        let now = self.now();
        self.effects.clear();
        let result = self.scheduler.execute(now, req, &mut self.effects);

        if let Ok(op_key) = result {
            self.inc.dirty.ops.insert(op_key);
            let is_new = self.admitted_set.insert(op_key);
            if is_new {
                self.admitted_ops.push(op_key);
                self.metrics.executes += 1;
                if let Some(op) = self.scheduler.operations().get(op_key) {
                    self.op_initial_seq.insert(op_key, op.seq);
                    self.op_max_priority.insert(op_key, op.priority);
                    self.metrics.pinned_admits += 1;
                }
            } else {
                self.metrics.dedups += 1;
            }

            self.verify_gate_audit(req_priority, req_source);
            if is_new {
                self.verify_operation_driven_placement(op_key);
            }
        }

        self.verify_effects("execute", false);
        self.check_invariants("execute");
        result
    }

    pub(crate) fn verify_gate_audit(&self, req_priority: i32, req_source: Option<SourceId>) {
        let has_gate_audit = self.effects.iter().any(|e| {
            matches!(
                e,
                Effect::AuditGateTier(audit)
                    if audit.priority == req_priority && audit.source == req_source
            )
        });
        if req_priority >= 200 {
            assert!(
                has_gate_audit,
                "seed={} step={}: priority {req_priority} must emit AuditGateTier",
                self.seed, self.step
            );
        } else {
            assert!(
                !self
                    .effects
                    .iter()
                    .any(|e| matches!(e, Effect::AuditGateTier(_))),
                "seed={} step={}: non-gate priority {req_priority} must not emit AuditGateTier",
                self.seed,
                self.step
            );
        }
    }

    /// Whether `entry` took `worker` through the yield of a singleton hold: the worker was held
    /// before the step for a higher tier, in a fleet with one drainable worker.
    pub(crate) fn is_singleton_yield(&self, worker: WorkerKey, entry: QueueKey) -> bool {
        let Some(before) = self.pre_workers.get(&worker) else {
            return false;
        };
        let Some(head) = before.held_head else {
            return false;
        };
        PriorityTier::from_priority(entry.priority.0) < PriorityTier::from_priority(head.priority.0)
            && self.scheduler.workers().drainable_workers(before.fleet) <= 1
    }

    pub(crate) fn verify_operation_driven_placement(&self, op_key: OperationKey) {
        let Some(op) = self.scheduler.operations().get(op_key) else {
            return;
        };
        let assigned = self.effects.iter().find_map(|e| match e {
            Effect::AssignWorker {
                worker,
                operation,
                backfill,
                ..
            } if *operation == op_key => Some((*worker, *backfill)),
            _ => None,
        });

        let entry = QueueKey::new(op.priority, op.seq, op_key);
        // A higher tier passes a hold only while it has dispatch credit. The queue exposes no
        // credit and a step can spend it between two placements, so the placement must be the best
        // worker under either reading: the held workers it may pass, or not. This oracle can
        // therefore no longer catch a higher tier passing a hold without credit, or refusing to
        // pass one with credit; `starvation.rs` covers the first through the drain of a held worker.
        let expect_with = |higher_tier_passes| {
            expected_best_worker(
                &self.pre_workers,
                &op.environment,
                op.candidates,
                op.reservation,
                entry,
                higher_tier_passes,
                |fleet, worker| {
                    self.scheduler
                        .queue()
                        .headrooms(fleet)
                        .find_map(|(head, held)| (held == worker).then_some(head))
                },
            )
        };
        let (expected_passing, expected) = (expect_with(true), expect_with(false));
        if let Some((worker, Some(gang_scheduler::BackfillKind::Speculative { shadow, .. }))) =
            assigned
        {
            assert!(
                expected.is_none(),
                "speculation cannot bypass a regular placement"
            );
            assert!(
                shadow > self.now().tick,
                "a speculative start must precede the shadow"
            );
            let fleet = self
                .pre_workers
                .get(&worker)
                .expect("registered worker")
                .fleet;
            assert!(
                self.scheduler
                    .queue()
                    .headrooms(fleet)
                    .any(|(head, held)| held == worker && head.key != op_key),
                "speculation requires a held worker"
            );
            return;
        }
        if let Some((worker, _)) = assigned
            && self.is_singleton_yield(worker, entry)
        {
            // Tier credit is not observable here, so `verify_held_assignment` judges the
            // yield; it can never bypass a regular placement.
            assert!(
                expected.is_none(),
                "seed={} step={}: a singleton yield cannot bypass a regular placement",
                self.seed,
                self.step
            );
            return;
        }
        let placed = assigned.map(|(worker, _)| worker);
        assert!(
            placed == expected || placed == expected_passing,
            "seed={} step={}: distributed placement for {op_key:?}: placed {placed:?}, best {expected:?} without passing a hold, {expected_passing:?} passing one",
            self.seed,
            self.step
        );
    }

    pub(crate) fn step_random(&mut self) {
        self.step += 1;
        let delta_ms = self.rng.range_u64(0, 3_000);
        self.advance_clock(delta_ms, true);

        match self.rng.range(100) {
            0..=21 => self.action_execute(),
            22..=32 => self.action_accept_or_decline(),
            33..=45 => self.action_executed(),
            46..=56 => self.action_completed(),
            57..=63 => self.action_keepalive(),
            64..=69 => self.action_register_worker(),
            70..=73 => self.action_worker_lost(),
            74..=77 => self.action_watch_unwatch_cancel(),
            78..=82 => self.action_cordon_or_retain(),
            83..=85 => self.action_going_away(),
            _ => self.action_timer_sweep(),
        }
    }

    pub(crate) fn action_execute(&mut self) {
        let req = self.build_random_request();
        let _ = self.execute_request(req);
    }

    pub(crate) fn action_register_worker(&mut self) {
        let (fleet_idx, instance) = if self.rng.chance(3, 4) {
            let idx = self.rng.range(self.instances.len());
            self.instances[idx].clone()
        } else {
            let fleet_idx = self.rng.range(self.catalog.len());
            self.next_inst_seq += 1;
            let inst = Arc::new(
                InstanceId::try_new(format!("i-dyn-{}", self.next_inst_seq))
                    .expect("valid instance"),
            );
            (fleet_idx, inst)
        };
        if self.scheduler.workers().fleet_workers(fleet_idx).len() >= self.fleet_worker_cap {
            return;
        }
        let stale = self.rng.chance(1, 10);
        let single_use = self.rng.chance(1, 6);
        let max_inflight = match self.rng.range(4) {
            0 => Some(NonZeroU32::new(1).expect("1")),
            1 => Some(NonZeroU32::new(2).expect("2")),
            2 => Some(NonZeroU32::new(4).expect("4")),
            _ => None,
        };
        let _ = self.register_new_worker(fleet_idx, instance, stale, single_use, max_inflight);
    }

    pub(crate) fn action_accept_or_decline(&mut self) {
        let offered: Vec<(WorkerKey, AttemptId)> = self
            .scheduler
            .attempts()
            .iter()
            .filter(|(_, a)| a.phase == AttemptPhase::Offered)
            .map(|(_, a)| (a.worker, a.id.clone()))
            .collect();
        if offered.is_empty() {
            return;
        }
        let (worker, attempt_id) = offered[self.rng.range(offered.len())].clone();
        let event = match self.rng.range(10) {
            0 => {
                self.metrics.declines_disk += 1;
                WorkerEvent::Decline {
                    attempt_id,
                    reason: DeclineReason::DiskShortage,
                }
            }
            1 => {
                self.metrics.declines_draining += 1;
                WorkerEvent::Decline {
                    attempt_id,
                    reason: DeclineReason::Draining,
                }
            }
            _ => {
                self.metrics.accepts += 1;
                WorkerEvent::Accept { attempt_id }
            }
        };
        self.deliver_worker_event(worker, event, "accept_or_decline", true);
    }

    pub(crate) fn action_executed(&mut self) {
        let runnable: Vec<(WorkerKey, AttemptId)> = self
            .scheduler
            .attempts()
            .iter()
            .filter(|(_, a)| matches!(a.phase, AttemptPhase::Offered | AttemptPhase::Running))
            .map(|(_, a)| (a.worker, a.id.clone()))
            .collect();
        if runnable.is_empty() {
            return;
        }
        let (worker, attempt_id) = runnable[self.rng.range(runnable.len())].clone();
        let killed = Termination::Killed;
        let (termination, oom_kills, side_mem, peak_mem_gib, peak_disk_gib) =
            match self.rng.range(14) {
                0 => (killed(KillCause::Oom), 1, false, 6, 2),
                1 => (killed(KillCause::MemoryPressure), 0, false, 10, 2),
                2 => (Termination::Exited, 0, true, 14, 2),
                3 => (killed(KillCause::Oom), 1, false, 40, 2),
                4 => (killed(KillCause::DiskPressure), 0, false, 2, 16),
                5 => (killed(KillCause::SoftDisk), 0, false, 2, 10),
                6 => (Termination::Cancelled, 0, false, 3, 3),
                7 => (Termination::DeadlineExceeded, 0, false, 3, 3),
                _ => (Termination::Exited, 0, false, 1, 1),
            };
        match termination {
            Termination::Cancelled | Termination::DeadlineExceeded => {
                self.metrics.executed_stops += 1;
            }
            Termination::Exited if oom_kills == 0 && !side_mem => {
                self.metrics.executed_ok += 1;
            }
            Termination::Exited | Termination::Killed(_) => self.metrics.executed_kills += 1,
        }
        let usage = AttemptUsage {
            cpu_pressure: None,
            io_pressure: None,
            cpu_starved: false,
            peak_memory: Some(Bytes::gib(peak_mem_gib)),
            peak_disk: Some(Bytes::gib(peak_disk_gib)),
            cpu_time: Some(Duration::from_millis(self.rng.range_u64(500, 4_000))),
            wall_time: Duration::from_millis(self.rng.range_u64(500, 3_000)),
            oom_kills,
        };
        let event = WorkerEvent::Executed(WorkerExecuted {
            attempt_id,
            usage,
            termination,
            side_channel_memory_failure: side_mem,
        });
        self.deliver_worker_event(worker, event, "executed", true);
    }

    pub(crate) fn action_completed(&mut self) {
        let executed: Vec<(WorkerKey, AttemptId, Timestamp)> = self
            .scheduler
            .attempts()
            .iter()
            .filter(|(_, a)| a.phase == AttemptPhase::Executed)
            .map(|(_, a)| {
                let start = a.accepted_at.unwrap_or(a.dispatched_at).wall;
                (a.worker, a.id.clone(), start)
            })
            .collect();
        if executed.is_empty() {
            return;
        }
        let (worker, attempt_id, start_wall) = executed[self.rng.range(executed.len())].clone();
        let status = if self.rng.chance(1, 6) {
            self.metrics.completed_fail += 1;
            CompletionStatus::Failed(WorkerFailure {
                code: WorkerFailureCode::Retryable(13),
                message: "simulated transient upload error".to_owned(),
                details: Vec::new(),
            })
        } else {
            self.metrics.completed_ok += 1;
            CompletionStatus::Ok
        };
        let end_wall = self.now().wall;
        let event = WorkerEvent::Completed(WorkerCompleted {
            attempt_id,
            status,
            execution_timestamps: Some((start_wall, end_wall)),
        });
        self.deliver_worker_event(worker, event, "completed", true);
    }

    pub(crate) fn action_keepalive(&mut self) {
        let workers: Vec<(WorkerKey, usize)> = self
            .scheduler
            .workers()
            .workers_sorted()
            .map(|(k, w)| (k, w.fleet))
            .collect();
        if workers.is_empty() {
            return;
        }
        let (worker, fleet) = workers[self.rng.range(workers.len())];
        let memory_capacity = if self.rng.chance(1, 5) {
            let cap_kb = self.catalog.fleets()[fleet]
                .capacity(property::MEMORY_KB)
                .unwrap_or(8 * 1024 * 1024);
            let pct = self.rng.range_u64(75, 100);
            let next = Bytes::kib((cap_kb * pct) / 100);
            if let Some(w) = self.scheduler.workers().get(worker) {
                let instance = Arc::clone(&w.instance);
                let affected: Vec<_> = self
                    .scheduler
                    .workers()
                    .workers_sorted()
                    .filter(|(_, candidate)| {
                        candidate.fleet == fleet
                            && candidate.instance == instance
                            && next < candidate.ledger.reserved().memory
                    })
                    .map(|(key, _)| key)
                    .collect();
                self.worker_lowered_mem.extend(affected);
            }
            Some(next)
        } else {
            None
        };
        let local_read_requests = self.rng.range_u64(1, 50);
        self.deliver_worker_event(
            worker,
            WorkerEvent::KeepAlive {
                cache: Some(gang_spi::WorkerCacheStats {
                    local_read_requests,
                    ..gang_spi::WorkerCacheStats::default()
                }),
                memory_capacity,
                load: None,
                inflight: Vec::new(),
            },
            "keepalive",
            true,
        );
    }

    pub(crate) fn action_worker_lost(&mut self) {
        let workers: Vec<WorkerKey> = self
            .scheduler
            .workers()
            .workers_sorted()
            .map(|(k, _)| k)
            .collect();
        if workers.is_empty() {
            return;
        }
        let worker = workers[self.rng.range(workers.len())];
        self.lose_worker(worker);
    }

    pub(crate) fn lose_worker(&mut self, worker: WorkerKey) {
        self.worker_lowered_mem.remove(&worker);
        self.metrics.worker_losses += 1;
        self.capture_pre_workers();
        self.seed_worker_lost_before(worker);
        let now = self.now();
        self.effects.clear();
        self.scheduler
            .on_worker_lost(now, worker, &mut self.effects);
        self.verify_effects("on_worker_lost", false);
        self.check_invariants("on_worker_lost");
    }

    pub(crate) fn action_watch_unwatch_cancel(&mut self) {
        let live: Vec<(OperationKey, OperationName)> = self
            .scheduler
            .operations()
            .iter()
            .filter(|(_, op)| !op.stage.is_terminal())
            .map(|(k, op)| (k, op.name.clone()))
            .collect();
        if live.is_empty() {
            return;
        }
        let (key, name) = live[self.rng.range(live.len())].clone();
        self.capture_pre_workers();
        self.seed_op_before(key);
        let now = self.now();
        self.effects.clear();
        match self.rng.range(3) {
            0 => {
                let _ = self.scheduler.watch(now, &name, None);
            }
            1 => {
                self.scheduler.unwatch(now, key, None, &mut self.effects);
            }
            _ => {
                self.metrics.cancels += 1;
                self.scheduler.cancel(now, key, &mut self.effects);
            }
        }
        self.verify_effects("watch_unwatch_cancel", false);
        self.check_invariants("watch_unwatch_cancel");
    }

    pub(crate) fn cancel_operation(&mut self, operation: OperationKey) {
        self.capture_pre_workers();
        self.seed_op_before(operation);
        self.effects.clear();
        self.scheduler
            .cancel(self.now(), operation, &mut self.effects);
        self.verify_effects("cancel_operation", false);
        self.check_invariants("cancel_operation");
    }

    pub(crate) fn action_cordon_or_retain(&mut self) {
        self.capture_pre_workers();
        let now = self.now();
        self.effects.clear();
        if self.rng.chance(2, 3) {
            self.metrics.cordons += 1;
            let idx = self.rng.range(self.instances.len());
            let (fleet_idx, inst) = self.instances[idx].clone();
            let fleet_name = self.fleet_name(fleet_idx);
            let draining = self.rng.chance(1, 2);
            if self.rng.chance(1, 8) {
                self.metrics.replacements += 1;
                self.scheduler
                    .replace_instance(
                        now,
                        &fleet_name,
                        &inst,
                        ReplacementReason::Rollout,
                        &mut self.effects,
                    )
                    .expect("known fleet");
            } else {
                self.scheduler
                    .set_draining(now, &fleet_name, &inst, draining, &mut self.effects)
                    .expect("known fleet");
            }
        } else {
            self.metrics.retain_drains += 1;
            let mut entries = Vec::new();
            for (fleet_idx, inst) in &self.instances {
                if self.rng.chance(1, 2) {
                    entries.push((self.fleet_name(*fleet_idx), Arc::clone(inst)));
                }
            }
            let census = Census::new(entries);
            self.scheduler.retain_drains(
                now,
                now.tick,
                Duration::from_secs(6),
                &census,
                &mut self.effects,
            );
        }
        self.verify_effects("cordon_or_retain", false);
        self.check_invariants("cordon_or_retain");
    }

    pub(crate) fn action_going_away(&mut self) {
        self.capture_pre_workers();
        let now = self.now();
        self.effects.clear();
        let workers: Vec<WorkerKey> = self
            .scheduler
            .workers()
            .workers_sorted()
            .map(|(k, _)| k)
            .collect();
        if let Some(&worker) = workers.get(self.rng.range(workers.len().max(1))) {
            self.inc.dirty.workers.insert(worker);
            self.scheduler
                .on_worker(now, worker, WorkerEvent::GoingAway, &mut self.effects);
        }
        self.verify_effects("going_away", false);
        self.check_invariants("going_away");
    }

    /// Makes `worker` ignore every `Kill`, as a worker that hangs without dying would.
    pub(crate) fn silence_worker(&mut self, worker: WorkerKey) {
        self.silent_workers.insert(worker);
    }

    /// A fake worker reports `event` to the scheduler, and the report is kept in the outbox.
    pub(crate) fn report(&mut self, worker: WorkerKey, event: WorkerEvent, context: &str) {
        let attempt = match &event {
            WorkerEvent::Accept { attempt_id } => attempt_id,
            WorkerEvent::Executed(executed) => &executed.attempt_id,
            WorkerEvent::Completed(completed) => &completed.attempt_id,
            other => unreachable!("a worker reports an attempt, not {other:?}"),
        };
        self.outbox.push((attempt.clone(), event.clone()));
        self.deliver_worker_event(worker, event, context, true);
    }

    /// A fake worker receives `Kill`. It latches the first one per attempt, as the real
    /// worker's kill latch does, and acknowledges it [`KILL_ACK_MS`] later.
    pub(crate) fn receive_kill(
        &mut self,
        worker: WorkerKey,
        attempt_id: AttemptId,
        reason: KillReason,
    ) {
        if self.silent_workers.contains(&worker)
            || self
                .pending_kills
                .iter()
                .any(|kill| kill.attempt_id == attempt_id)
        {
            return;
        }
        self.pending_kills.push(PendingKill {
            due_ms: self.tick_ms + KILL_ACK_MS,
            worker,
            attempt_id,
            reason,
        });
    }

    /// Delivers the acknowledgement of every kill due by now, in arrival order, and returns the
    /// effects they caused. The worker's contract, from the phase the scheduler sees:
    ///
    /// - `Offered`: the worker accepted on receipt and aborted before running the action, so it
    ///   reports `Accept`, then `Completed` failed with the reason's status code
    ///   (`KillReason::acknowledgement`).
    /// - `Running`: `Executed` with the reason's termination, then `Completed` failed with the
    ///   reason's status code (`KillReason::acknowledgement`).
    /// - `Executed`: the process already ended; the natural `Completed` is not the kill's to send.
    /// - Unknown attempt or lost worker: nothing; the worker has no attempt to stop.
    pub(crate) fn acknowledge_due_kills(&mut self) -> Vec<Effect> {
        let (due, later): (Vec<_>, Vec<_>) = std::mem::take(&mut self.pending_kills)
            .into_iter()
            .partition(|kill| kill.due_ms <= self.tick_ms);
        self.pending_kills = later;
        let mut caused = Vec::new();
        for kill in due {
            if self.scheduler.workers().get(kill.worker).is_none() {
                continue;
            }
            let attempts = self.scheduler.attempts();
            let Some(phase) = attempts
                .lookup_id(&kill.attempt_id)
                .and_then(|key| attempts.get(key))
                .map(|attempt| attempt.phase)
            else {
                continue;
            };
            let acknowledgement = kill.reason.acknowledgement();
            let completed = || {
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id: kill.attempt_id.clone(),
                    status: CompletionStatus::Failed(WorkerFailure {
                        code: WorkerFailureCode::Retryable(acknowledgement.status_code),
                        message: "attempt killed".to_owned(),
                        details: Vec::new(),
                    }),
                    execution_timestamps: None,
                })
            };
            let mut events = Vec::new();
            match phase {
                AttemptPhase::Offered => {
                    events.push(WorkerEvent::Accept {
                        attempt_id: kill.attempt_id.clone(),
                    });
                    events.push(completed());
                }
                AttemptPhase::Running => {
                    events.push(WorkerEvent::Executed(WorkerExecuted {
                        attempt_id: kill.attempt_id.clone(),
                        usage: AttemptUsage::default(),
                        termination: acknowledgement.termination.into(),
                        side_channel_memory_failure: false,
                    }));
                    events.push(completed());
                }
                AttemptPhase::Executed => {}
            }
            for event in events {
                self.report(kill.worker, event, "kill acknowledgement");
                caused.extend(self.effects.iter().cloned());
            }
        }
        caused
    }

    pub(crate) fn action_timer_sweep(&mut self) {
        let acknowledged = self.acknowledge_due_kills();
        self.metrics.timer_sweeps += 1;
        self.capture_pre_workers();
        let now = self.now();
        self.seed_timer_before(now.tick);
        self.effects.clear();
        self.scheduler.on_timer(now, &mut self.effects);
        if let Some(next) = self.scheduler.next_deadline() {
            assert!(
                next > now.tick,
                "seed={} step={}: next_deadline {next:?} <= now.tick {:?}",
                self.seed,
                self.step,
                now.tick
            );
        }
        self.verify_effects("on_timer", true);
        self.check_invariants("on_timer");
        // Each acknowledgement was verified against its own pre-step state when delivered; a
        // scenario reading the sweep's effects sees them in chronological order before `on_timer`.
        if !acknowledged.is_empty() {
            let sweep = self.effects.as_slice().to_vec();
            self.effects.clear();
            for effect in acknowledged.into_iter().chain(sweep) {
                self.effects.push(effect);
            }
        }
    }

    pub(crate) fn deliver_worker_event(
        &mut self,
        worker: WorkerKey,
        event: WorkerEvent,
        context: &str,
        check_now: bool,
    ) {
        self.capture_pre_workers();
        self.seed_worker_event_before(worker, &event);
        let now = self.now();
        self.effects.clear();
        self.scheduler
            .on_worker(now, worker, event, &mut self.effects);
        self.verify_effects(context, false);
        self.count_placeable_scan();
        if check_now {
            self.check_invariants(context);
        }
    }

    /// Counts a worker event that ran a fleet scan after which the watched action is still
    /// queued although it fits a worker: that scan passed it over. Only events that scan the
    /// fleet may be delivered while an action is watched.
    pub(crate) fn count_placeable_scan(&mut self) {
        let Some(watch) = &mut self.liveness else {
            return;
        };
        let Some(op) = self.scheduler.operations().get(watch.operation) else {
            return;
        };
        if op.stage == OperationStage::Queued
            && select_worker_for_operation(op, self.scheduler.workers()).is_some()
        {
            watch.placeable_scans += 1;
        }
    }

    /// The queue's incremental pending counts and oldest ticks agree with a walk of every
    /// queued operation: a cell is empty exactly when its count is zero, an oldest tick it
    /// reports is the minimum the walk finds, and it may be unknown only until the next
    /// repair, after which every cell is exact.
    pub(crate) fn check_pending_cells(&mut self, context: &str) {
        let walk = |sim: &Sim| {
            let mut found: HashMap<(PriorityTier, &'static str), (u64, Tick)> = HashMap::new();
            for (_, op) in sim.scheduler.operations().iter() {
                if op.stage != OperationStage::Queued {
                    continue;
                }
                let Some(reason) = sim.scheduler.queue().pending_reason(op) else {
                    continue;
                };
                let tier = PriorityTier::from_priority(op.priority);
                let cell = found
                    .entry((tier, reason))
                    .or_insert((0, op.queued_at.tick));
                cell.0 += 1;
                cell.1 = cell.1.min(op.queued_at.tick);
            }
            found
        };
        let check = |sim: &Sim, repaired: bool| {
            let found = walk(sim);
            for (tier, reason, count, oldest) in sim.scheduler.queue().pending_cells() {
                let walked = found.get(&(tier, reason)).copied();
                let what = format!(
                    "seed={} step={} {context}: {tier:?}/{reason} count {count}, oldest \
                         {oldest:?}, walk {walked:?}",
                    sim.seed, sim.step
                );
                assert_eq!(count, walked.map_or(0, |(count, _)| count), "{what}");
                match oldest {
                    OldestQueued::Empty => assert_eq!(count, 0, "{what}"),
                    OldestQueued::Since(tick) => {
                        assert_eq!(Some(tick), walked.map(|(_, tick)| tick), "{what}");
                    }
                    OldestQueued::Unknown => {
                        assert!(!repaired && count > 0, "{what}");
                    }
                }
            }
        };
        check(self, false);
        self.scheduler.repair_pending_oldest();
        check(self, true);
    }

    pub(crate) fn check_liveness(&self, context: &str) {
        let Some(watch) = &self.liveness else {
            return;
        };
        assert!(
            watch.placeable_scans <= watch.bound,
            "seed={} step={} {context}: a queued action that fits a worker was passed over \
                 by {} fleet scans, bound {}",
            self.seed,
            self.step,
            watch.placeable_scans,
            watch.bound
        );
    }

    pub(crate) fn verify_effects(&mut self, context: &str, allow_pre_capacity_change: bool) {
        self.step_releases = self.drain_headroom_events();
        self.seed_from_effects();
        let effects_snapshot: Vec<Effect> = self.effects.as_slice().to_vec();
        for effect in effects_snapshot {
            match effect {
                Effect::AssignWorker {
                    worker,
                    attempt,
                    attempt_id,
                    operation,
                    cpu_weight,
                    reservation,
                    deadline,
                    deadline_wall,
                    backfill,
                    ..
                } => {
                    self.verify_assign_effect(
                        worker,
                        attempt,
                        &attempt_id,
                        operation,
                        cpu_weight,
                        reservation,
                        deadline,
                        deadline_wall,
                        backfill,
                        context,
                        allow_pre_capacity_change,
                    );
                }
                Effect::NotifyWatchers { operation, event } => {
                    if matches!(
                        event,
                        OperationUpdate::Completed
                            | OperationUpdate::Failed(_)
                            | OperationUpdate::Cancelled(_)
                    ) {
                        let prev = self.terminal_events.insert(operation, event.clone());
                        assert!(
                            prev.is_none(),
                            "seed={} step={} ({context}): op {operation:?} duplicate terminal event: prev={prev:?}, new={event:?}",
                            self.seed,
                            self.step
                        );
                        self.scheduler.forget_terminal(operation);
                    }
                }
                Effect::AuditGateTier(audit) => {
                    assert!(
                        audit.priority >= 200,
                        "seed={} step={} ({context}): AuditGateTier for priority {}",
                        self.seed,
                        self.step,
                        audit.priority
                    );
                }
                Effect::CloseWorker { worker } => {
                    self.worker_lowered_mem.remove(&worker);
                }
                Effect::KillWorker {
                    worker,
                    attempt_id,
                    reason,
                    ..
                } => self.receive_kill(worker, attempt_id, reason),
                Effect::SetWorkerDraining { .. }
                | Effect::RehomeWorker { .. }
                | Effect::RecordObservation(_)
                | Effect::RecordAttempt { .. }
                | Effect::BackfillPreemptions { .. }
                | Effect::BackfillFenceRefused { .. }
                | Effect::BackfillWastedCpu(_)
                | Effect::BackfillHeadStarted { .. }
                | Effect::QueueWaitEnded { .. }
                | Effect::Requeued { .. }
                | Effect::PendingReason { .. }
                | Effect::ClientLessArmed { .. } => {}
            }
        }
        self.verify_hold_releases(context);
        self.verify_released_heads_keep_rank(context);
    }

    /// Whether the hold `head` had on `worker` before this step still stands.
    pub(crate) fn holds(&self, fleet: usize, head: QueueKey, worker: WorkerKey) -> bool {
        self.scheduler
            .queue()
            .headrooms(fleet)
            .any(|hold| hold == (head, worker))
    }

    /// Judges each hold present before this step by its head, wherever it now pins: a hold
    /// that moved still holds, and one whose head left the queue went with it. Every other
    /// vanished hold needs a release counted under a reason other than dispatch: per tier,
    /// the step counts at least as many as holds of that tier vanished across all fleets.
    pub(crate) fn verify_hold_releases(&self, context: &str) {
        let mut vanished = [0_u64; PriorityTier::DISPATCH_ORDER.len()];
        for before in self.pre_workers.values() {
            let Some(head) = before.held_head else {
                continue;
            };
            let still_held = self
                .scheduler
                .queue()
                .headrooms(before.fleet)
                .any(|(held, _)| held == head);
            let still_queued = self.scheduler.operations().get(head.key).is_some_and(|op| {
                op.stage == OperationStage::Queued
                    && QueueKey::new(op.priority, op.seq, head.key) == head
            });
            if !still_held && still_queued {
                vanished[PriorityTier::from_priority(head.priority.0).dispatch_index()] += 1;
            }
        }
        assert!(
            vanished
                .iter()
                .zip(self.step_releases)
                .all(|(&vanished, released)| vanished <= released),
            "seed={} step={} ({context}): holds vanished {vanished:?} beyond releases {:?}",
            self.seed,
            self.step,
            self.step_releases
        );
    }

    /// A hold candidate is an aged action that fits no worker now (EASY: its placement fails
    /// for capacity). A candidate that lost its hold this step while it could still drain
    /// that worker must not rank ahead of a holder of its tier in that fleet whose worker it
    /// could drain: whether its tier gave back a slot it borrowed beyond its weighted share or
    /// a higher-ranked head of its tier took the slot, the hold that gives way is always its
    /// tier's youngest. A head that now fits
    /// a worker is left to placement, and one whose own worker no longer fits it lost its hold
    /// as ineligible and takes a new one when its fleet is scanned.
    pub(crate) fn verify_released_heads_keep_rank(&self, context: &str) {
        let queue = self.scheduler.queue();
        let workers = self.scheduler.workers();
        let now = self.now().tick;
        let wait = self.scheduler.policy().actions.headroom.wait.get();
        for (&pinned, before) in &self.pre_workers {
            let Some(released) = before.held_head else {
                continue;
            };
            let Some(op) = self.scheduler.operations().get(released.key) else {
                continue;
            };
            let still_queued = op.stage == OperationStage::Queued
                && QueueKey::new(op.priority, op.seq, released.key) == released;
            let unheld = op
                .candidates
                .into_iter()
                .all(|fleet| queue.headrooms(fleet).all(|(held, _)| held != released));
            let drains_own = workers
                .get(pinned)
                .is_some_and(|worker| drainable(worker, op));
            let candidate = op.queued_since.tick + wait <= now
                && !workers
                    .workers_sorted()
                    .any(|(_, worker)| fits_now(worker, op));
            if !(still_queued && unheld && drains_own && candidate) {
                continue;
            }
            for (holder, worker) in queue.headrooms(before.fleet) {
                let inverted = PriorityTier::from_priority(holder.priority.0)
                    == PriorityTier::from_priority(released.priority.0)
                    && released < holder
                    && workers
                        .get(worker)
                        .is_some_and(|worker| drainable(worker, op));
                assert!(
                    !inverted,
                    "seed={} step={} ({context}): {released:?} lost its hold while younger {holder:?} of its tier keeps {worker:?}",
                    self.seed, self.step
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn verify_assign_effect(
        &mut self,
        worker: WorkerKey,
        attempt: AttemptKey,
        attempt_id: &AttemptId,
        operation: OperationKey,
        cpu_weight: CpuWeight,
        reservation: ActionResources,
        deadline: Tick,
        deadline_wall: Timestamp,
        backfill: Option<gang_scheduler::BackfillKind>,
        context: &str,
        allow_pre_capacity_change: bool,
    ) {
        let now = self.now();
        let budget = self.scheduler.policy().attempt_budget;
        self.metrics.assigns += 1;
        assert!(
            !self.scheduler.handoff().is_active(),
            "seed={} step={} ({context}): AssignWorker emitted during handoff",
            self.seed,
            self.step
        );
        assert_eq!(deadline, now.tick + budget);
        assert_eq!(deadline_wall, now.wall + budget);
        let op = self
            .scheduler
            .operations()
            .get(operation)
            .expect("assigned op exists");
        self.verify_held_assignment(worker, operation, op.priority, backfill, deadline, context);
        // The weight belongs to the attempt, which holds its own copy of the reservation it
        // was dispatched with. The operation's reservation is only the plan its next
        // placement uses, and a refit later in the same call may change it, so the weight is
        // checked against the attempt's reservation, not the operation's.
        let reserved = self
            .scheduler
            .attempts()
            .get(attempt)
            .expect("assigned attempt")
            .reservation
            .cpu_millicores;
        assert_eq!(cpu_weight, weight_for_reservation(op.priority, reserved));
        verify_exact_qos_weight(op.priority, reserved, cpu_weight, self.seed, self.step);
        assert!(self.scheduler.attempts().get(attempt).is_some());
        assert_eq!(
            self.scheduler.attempts().lookup_id(attempt_id),
            Some(attempt)
        );
        let w = self
            .scheduler
            .workers()
            .get(worker)
            .expect("assigned worker connected");
        assert!(
            !w.drain().blocks_assignment() && !w.has_disk_hold() && op.candidates.contains(w.fleet),
            "seed={} step={} ({context}): assigned to ineligible worker {worker:?}",
            self.seed,
            self.step
        );
        if !allow_pre_capacity_change && let Some(pre) = self.pre_workers.get(&worker) {
            assert_eq!(pre.fleet, w.fleet);
        }
        let reserved = w.ledger.reserved();
        let cap = w.ledger.capacity();
        assert!(
            reserved.cpu_millicores <= cap.cpu_millicores
                && reserved.memory <= cap.memory
                && reserved.disk <= cap.disk,
            "seed={} step={} ({context}): assignment {reservation:?} overflowed capacity {cap:?}",
            self.seed,
            self.step
        );
    }

    /// Judges an assignment to a worker held before this step, so a hold released and retaken
    /// inside one scan cannot hide a refill. The holder and higher tiers pass, a speculative
    /// fill must end inside its shadow, and a singleton hold yields to lower tiers. Any other
    /// refill needs that very hold to be gone after the step; `verify_hold_releases` then
    /// requires a counted release for it.
    pub(crate) fn verify_held_assignment(
        &self,
        worker: WorkerKey,
        operation: OperationKey,
        priority: i32,
        backfill: Option<gang_scheduler::BackfillKind>,
        deadline: Tick,
        context: &str,
    ) {
        let Some(before) = self.pre_workers.get(&worker) else {
            return;
        };
        let Some(head) = before.held_head else {
            return;
        };
        let tier = PriorityTier::from_priority(priority);
        let held_tier = PriorityTier::from_priority(head.priority.0);
        let speculative = matches!(
            backfill,
            Some(gang_scheduler::BackfillKind::Speculative { shadow, .. })
                if self.now().tick < shadow && shadow < deadline
        );
        if operation == head.key || tier > held_tier || speculative {
            return;
        }
        // Re-planning gives a younger head's worker to an older head of its tier that can
        // start there, and the younger may take it back once the older is running.
        let older = self
            .scheduler
            .operations()
            .get(operation)
            .is_some_and(|op| QueueKey::new(op.priority, op.seq, operation) < head);
        if tier == held_tier && older {
            return;
        }
        // Tier credit is not observable here, and the yield depends on the fleet at placement
        // time, which the step's own event (a loss, a cordon) may already have shrunk: the
        // pre-step count rejects such yields. After placement a step only lowers the count (a
        // single-use worker that takes an attempt stops draining), so the post-step count
        // never rejects a yield; it can excuse one only when such a worker in the same fleet
        // was assigned later in the step.
        if tier < held_tier && self.scheduler.workers().drainable_workers(before.fleet) <= 1 {
            return;
        }
        assert!(
            !self.holds(before.fleet, head, worker),
            "seed={} step={} ({context}): {operation:?} refilled {worker:?} held by {head:?} before the step",
            self.seed,
            self.step
        );
    }

    /// Runs all ten full-state checks (including read-API projection parity and
    /// `repair_pending_oldest`). Used at scenario checkpoints and as the oracle in `checker.rs`.
    pub(crate) fn check_full(&mut self, context: &str) {
        self.check_distinct_pins(context);
        self.check_worker_ledgers(context);
        self.check_attempt_indices(context);
        self.check_operations_and_queue(context);
        self.check_snapshot_parity(context);
        self.check_replacement_cordons(context);
        self.check_listing_parity(context);
        self.check_capacity(context);
        self.check_liveness(context);
        self.check_pending_cells(context);
    }

    /// Declared observations outlive their workers, and every capacity change refits the live
    /// actions: each keeps every admitted fleet that may hold its demand as a candidate, and
    /// no queued one reserves more memory than all of its candidates offer.
    pub(crate) fn check_capacity(&mut self, context: &str) {
        let capacity = self.scheduler.capacity();
        capacity.observed_capacity(&mut self.observed_rows);
        let current: BTreeSet<(usize, String)> = self
            .observed_rows
            .iter()
            .filter_map(|row| {
                let instance_type = row.instance_type.as_ref()?;
                self.catalog.fleets()[row.fleet]
                    .instance_types()
                    .contains(instance_type)
                    .then(|| (row.fleet, instance_type.as_str().to_owned()))
            })
            .collect();
        assert!(
            self.declared_observed.is_subset(&current),
            "seed={} step={} ({context}): a declared observation was forgotten",
            self.seed,
            self.step
        );
        self.declared_observed = current;
        let fleets = capacity.current().fleets();
        let observed = capacity.memory_observed();
        let fleet_memory: Vec<(u64, bool)> = fleets
            .iter()
            .enumerate()
            .map(|(fleet, properties)| {
                (
                    properties.capacity(property::MEMORY_KB).unwrap_or(0),
                    observed.contains(fleet),
                )
            })
            .collect();
        let live = self
            .scheduler
            .operations()
            .iter()
            .filter(|(_, op)| !op.stage.is_terminal())
            .count();
        if !self.fleet_memory.is_empty() && fleet_memory != self.fleet_memory && live > 0 {
            self.metrics.capacity_refits += 1;
        }
        self.fleet_memory = fleet_memory;
        for (key, op) in self.scheduler.operations().iter() {
            if op.stage.is_terminal() {
                continue;
            }
            // A running action is refitted to the fleets serving its rootfs when it requeues.
            let follows = op.stage == OperationStage::Queued;
            if let Some(profile) = self.scheduler.profile(key).filter(|_| follows) {
                let may_hold = candidate_fleets(
                    capacity.current(),
                    profile.admitted(
                        capacity.current(),
                        &op.environment,
                        self.scheduler.workers(),
                    ),
                    profile.memory_demand,
                    observed,
                    (op.escalated_memory, op.escalated_disk),
                );
                assert!(
                    op.candidates & may_hold == may_hold,
                    "seed={} step={} ({context}): {key:?} has candidates {:?}, \
                         missing admitted fleets {may_hold:?} that may hold it",
                    self.seed,
                    self.step,
                    op.candidates
                );
            }
            if op.stage != OperationStage::Queued {
                continue;
            }
            let largest_kb = op
                .candidates
                .iter()
                .filter_map(|fleet| fleets[fleet].limit(property::MEMORY_KB))
                .max()
                .unwrap_or(0);
            assert!(
                op.reservation.memory.get() / 1024 <= largest_kb,
                "seed={} step={} ({context}): queued {key:?} reserves {:?}, \
                     above every candidate's {largest_kb} KiB",
                self.seed,
                self.step,
                op.reservation.memory
            );
        }
    }

    /// Holds pin distinct workers, so no worker answers to two heads, and the worker index
    /// agrees with the holds in both directions.
    pub(crate) fn check_distinct_pins(&self, context: &str) {
        let queue = self.scheduler.queue();
        for fleet in 0..self.catalog.len() {
            for (head, worker) in queue.headrooms(fleet) {
                assert_eq!(
                    queue.holder_of(fleet, worker),
                    Some(head),
                    "seed={} step={} ({context}): the worker index misses {head:?} on {worker:?}",
                    self.seed,
                    self.step
                );
            }
            for (worker, record) in self.scheduler.workers().workers_sorted() {
                if record.fleet != fleet {
                    continue;
                }
                if let Some(head) = queue.holder_of(fleet, worker) {
                    assert!(
                        queue.headrooms(fleet).any(|hold| hold == (head, worker)),
                        "seed={} step={} ({context}): the worker index names {head:?} on {worker:?} without its hold",
                        self.seed,
                        self.step
                    );
                }
            }
            let mut pinned: Vec<WorkerKey> = self
                .scheduler
                .queue()
                .headrooms(fleet)
                .map(|(_, worker)| worker)
                .collect();
            let holds = pinned.len();
            pinned.sort_unstable();
            pinned.dedup();
            assert_eq!(
                pinned.len(),
                holds,
                "seed={} step={} ({context}): two holds pin one worker in fleet {fleet}",
                self.seed,
                self.step
            );
        }
    }

    pub(crate) fn check_worker_ledgers(&mut self, context: &str) {
        let workers = self.scheduler.workers();
        let attempts = self.scheduler.attempts();
        for (w_key, worker) in workers.workers_sorted() {
            let mut sum_cpu = 0_u64;
            let mut sum_mem = 0_u64;
            let mut sum_disk = 0_u64;
            let mut expected_inflight = 0_u32;
            let mut expected_gate = 0_u32;

            for &att_key in attempts.worker_attempts(w_key) {
                let att = attempts.get(att_key).expect("indexed worker attempt");
                assert_eq!(att.worker, w_key);
                sum_disk = sum_disk.saturating_add(att.reservation.disk.get());
                if matches!(att.phase, AttemptPhase::Offered | AttemptPhase::Running) {
                    sum_cpu = sum_cpu.saturating_add(att.reservation.cpu_millicores);
                    sum_mem = sum_mem.saturating_add(att.reservation.memory.get());
                    expected_inflight += 1;
                    if att.tier.is_gate() {
                        expected_gate += 1;
                    }
                }
            }

            let reserved = worker.ledger.reserved();
            let capacity = worker.ledger.capacity();
            assert_eq!(
                (
                    reserved.cpu_millicores,
                    reserved.memory.get(),
                    reserved.disk.get()
                ),
                (sum_cpu, sum_mem, sum_disk),
                "seed={} step={} ({context}): worker {w_key:?} ledger drift",
                self.seed,
                self.step
            );
            assert_eq!(worker.inflight_attempts, expected_inflight);
            assert_eq!(worker.gate_running, expected_gate);
            assert!(reserved.cpu_millicores <= capacity.cpu_millicores);
            assert!(reserved.disk <= capacity.disk);
            if reserved.memory <= capacity.memory {
                self.worker_lowered_mem.remove(&w_key);
            } else {
                assert!(
                    self.worker_lowered_mem.contains(&w_key),
                    "seed={} step={} ({context}): worker {w_key:?} memory overflow",
                    self.seed,
                    self.step
                );
            }
            if let Some(max) = worker.max_inflight {
                assert!(worker.inflight_attempts <= max.get());
            }
            if worker.is_single_use() {
                assert!(worker.inflight_attempts <= 1);
                if worker.is_single_use_exhausted() {
                    assert_eq!(worker.inflight_attempts, 0);
                }
            }
        }
    }

    pub(crate) fn check_attempt_indices(&self, context: &str) {
        let workers = self.scheduler.workers();
        let attempts = self.scheduler.attempts();
        let ops = self.scheduler.operations();
        for (att_key, att) in attempts.iter() {
            assert!(
                workers.get(att.worker).is_some(),
                "seed={} step={} ({context}): orphaned attempt {att_key:?}",
                self.seed,
                self.step
            );
            assert!(attempts.worker_attempts(att.worker).contains(&att_key));
            assert_eq!(attempts.lookup_id(&att.id), Some(att_key));
            if let Some(lease) = att.backfill_lease() {
                let fleet = workers.get(att.worker).expect("worker").fleet;
                let queue = self.scheduler.queue();
                let holder = queue
                    .headrooms(fleet)
                    .find_map(|(head, worker)| {
                        (worker == att.worker && head.key == lease.holder).then_some(head)
                    })
                    .expect("every speculative lease must have a live hold");
                assert!(
                    lease.shadow
                        <= queue
                            .backfill_lease_bound(fleet, holder)
                            .expect("lease bound")
                );
            }
            if context == "on_timer"
                && let Some(cleanup) = att.backfill_cleanup_deadline()
            {
                assert!(
                    cleanup > self.now().tick,
                    "seed={}: overdue cleanup is still charged to a connected worker",
                    self.seed
                );
            }
            if att.owns_operation() {
                let op = ops.get(att.operation).expect("owned attempt op exists");
                assert_eq!(op.stage, OperationStage::Running);
                assert_eq!(attempts.active_for_operation(att.operation), Some(att_key));
            }
        }
    }

    pub(crate) fn check_operations_and_queue(&mut self, context: &str) {
        let ops = self.scheduler.operations();
        let queue = self.scheduler.queue();
        let attempts = self.scheduler.attempts();
        let workers = self.scheduler.workers();
        let actions_cfg = &self.scheduler.policy().actions;

        self.expected_queued.clear();
        let mut expected_dedup_count = 0_usize;

        for (op_key, op) in ops.iter() {
            assert_eq!(
                op.cpu_weight,
                weight_for_reservation(op.priority, op.reservation.cpu_millicores)
            );
            if let Some(&init_seq) = self.op_initial_seq.get(&op_key) {
                assert_eq!(op.seq, init_seq);
            }
            if let Some(&prev_prio) = self.op_max_priority.get(&op_key) {
                assert!(op.priority >= prev_prio);
            }
            self.op_max_priority.insert(op_key, op.priority);

            assert!(op.retry_counts.generic <= actions_cfg.max_job_retries.get());
            assert!(op.retry_counts.worker_loss <= actions_cfg.max_worker_loss_retries.get());
            assert!(op.retry_counts.memory_steps <= actions_cfg.memory.max_steps.get());
            assert!(op.retry_counts.disk_steps <= actions_cfg.disk.max_steps.get());

            match op.stage {
                OperationStage::Queued => {
                    self.expected_queued
                        .push(QueueKey::new(op.priority, op.seq, op_key));
                    assert!(attempts.active_for_operation(op_key).is_none());
                }
                OperationStage::Running => {
                    let att_key = attempts
                        .active_for_operation(op_key)
                        .expect("Running op has active attempt");
                    let att = attempts.get(att_key).expect("active attempt exists");
                    assert_eq!(att.operation, op_key);
                    assert!(att.owns_operation());
                    assert!(workers.get(att.worker).is_some());
                }
                OperationStage::Completed | OperationStage::Cancelled => {
                    panic!(
                        "seed={} step={} ({context}): terminal operation {op_key:?} ({}) survived effect delivery",
                        self.seed, self.step, op.name
                    );
                }
            }

            if !op.stage.is_terminal() {
                assert_eq!(ops.lookup_name(&op.name), Some(op_key));
                if !op.skip_cache_lookup {
                    expected_dedup_count += 1;
                    assert_eq!(
                        ops.lookup_dedup(op.action_digest, &op.platform_key),
                        Some(op_key)
                    );
                }
            }
        }

        for key in self.op_initial_seq.keys() {
            if ops.get(*key).is_none() {
                assert!(
                    self.terminal_events.contains_key(key),
                    "seed={} step={} ({context}): removed operation {key:?} has no actor cleanup event",
                    self.seed,
                    self.step
                );
            }
        }

        // Pigeonhole: every live non-skip op maps to itself AND dedup_len equals their count,
        // proving zero terminal or leaked entries remain in `dedup`.
        assert_eq!(
            ops.dedup_len(),
            expected_dedup_count,
            "seed={} step={} ({context}): dedup map leaked stale/terminal entry",
            self.seed,
            self.step
        );

        self.expected_queued.sort();
        assert_eq!(queue.len(), self.expected_queued.len());
        for (actual, expected) in queue.global_iter().zip(&self.expected_queued) {
            assert_eq!(actual, *expected);
        }

        for fleet_idx in 0..self.catalog.len() {
            let expected_iter = self.expected_queued.iter().copied().filter(|entry| {
                ops.get(entry.key)
                    .is_some_and(|op| op.candidates.contains(fleet_idx))
            });
            let actual_iter = queue.fleet_iter(fleet_idx).expect("valid fleet");
            assert!(actual_iter.eq(expected_iter));
        }
    }

    pub(crate) fn check_snapshot_parity(&mut self, context: &str) {
        let now = self.now();
        self.scheduler.snapshot(now, &mut self.snap);
        assert_eq!(
            self.snap.completed,
            self.scheduler.attempts().completed_count(),
            "seed={} step={} ({context}): snapshot.completed drift",
            self.seed,
            self.step
        );
        assert_eq!(self.snap.source_rates_at, now.tick);
        assert_eq!(
            self.snap.workers.len(),
            self.scheduler.workers().worker_count()
        );
        for pair in self.snap.workers.windows(2) {
            assert!(pair[0].id < pair[1].id);
        }
        for ws in &self.snap.workers {
            let w_key = self
                .scheduler
                .workers()
                .lookup_id(&ws.id)
                .expect("snapshot worker");
            let w = self.scheduler.workers().get(w_key).expect("worker");
            assert_eq!(ws.running_actions, w.inflight_attempts);
            assert_eq!(ws.capacity, Some(w.ledger.capacity()));
            assert_eq!(ws.reserved, Some(w.ledger.reserved()));
            assert_eq!(ws.draining, w.drain().is_draining());
            assert_eq!(ws.current_build, w.is_current_build());
        }
        assert_eq!(self.snap.queued.len(), self.scheduler.queue().len());
        for pair in self.snap.queued.windows(2) {
            assert!(pair[0].priority >= pair[1].priority);
        }
        let expected_executing = self.count_executing();
        assert_eq!(self.snap.executing.len(), expected_executing);
        for exec in &self.snap.executing {
            assert!(exec.worker < self.snap.workers.len());
        }
        assert_eq!(self.snap.cordons.len(), self.scheduler.cordons().len());
        for cordon in &self.snap.cordons {
            assert_eq!(
                cordon.replacing.is_some(),
                self.scheduler
                    .cordons()
                    .is_replacing(cordon.fleet, &cordon.instance),
                "seed={} step={} ({context}): snapshot replacing flag drift",
                self.seed,
                self.step
            );
        }
    }

    /// A replacement cordon is permanent: every connection of the instance stays cordoned,
    /// draining and out of dispatch, whatever uncordon or registration happened since.
    pub(crate) fn check_replacement_cordons(&self, context: &str) {
        let workers = self.scheduler.workers();
        for (_, worker) in workers.workers_sorted() {
            if !self
                .scheduler
                .cordons()
                .is_replacing(worker.fleet, &worker.instance)
            {
                continue;
            }
            assert!(
                worker.drain().is_cordoned()
                    && worker.drain().is_draining()
                    && worker.drain().blocks_assignment()
                    && !worker.is_available_for_dispatch(),
                "seed={} step={} ({context}): worker on replacing instance {:?} is dispatchable",
                self.seed,
                self.step,
                worker.instance
            );
        }
    }

    pub(crate) fn check_listing_parity(&mut self, _context: &str) {
        let expected_running = self.count_listed_running();
        let total_queued = self.scheduler.queue().len();

        self.scheduler.actions(
            ListingLimits {
                running: 2,
                queued: 3,
            },
            &mut self.view,
        );
        assert_eq!(self.view.running.len(), expected_running.min(2));
        assert_eq!(
            self.view.running.len() + usize::try_from(self.view.truncated_running).expect("fits"),
            expected_running
        );
        assert_eq!(self.view.queued.len(), total_queued.min(3));
        assert_eq!(
            self.view.queued.len() + usize::try_from(self.view.truncated_queued).expect("fits"),
            total_queued
        );
        let mut listed = self.view.queued.iter().peekable();
        let mut tier_seen = [false; 3];
        let mut skipped_non_head = false;
        for entry in self.scheduler.queue().global_iter() {
            let op = self
                .scheduler
                .operations()
                .get(entry.key)
                .expect("queued op");
            let in_sample = listed
                .peek()
                .is_some_and(|row| row.info.op == op.name.as_str());
            let seen = &mut tier_seen[PriorityTier::from_priority(op.priority).dispatch_index()];
            if !*seen {
                assert!(
                    in_sample,
                    "a sample of three must include every nonempty tier's head"
                );
                *seen = true;
            } else if in_sample {
                assert!(
                    !skipped_non_head,
                    "extra sample slots take the highest ranked remaining work"
                );
            } else {
                skipped_non_head = true;
            }
            if in_sample {
                assert_eq!(
                    listed.next().expect("matched row").info.priority,
                    op.priority
                );
            }
        }
        assert!(
            listed.next().is_none(),
            "every sample row belongs to the queue in global order"
        );

        if self.step.is_multiple_of(10) {
            self.check_full_listing(expected_running, total_queued);
        }
    }

    pub(crate) fn check_full_listing(&mut self, expected_running: usize, total_queued: usize) {
        self.scheduler.actions(
            ListingLimits {
                running: usize::MAX,
                queued: usize::MAX,
            },
            &mut self.view,
        );
        assert_eq!(self.view.truncated_running, 0);
        assert_eq!(self.view.truncated_queued, 0);
        assert_eq!(self.view.running.len(), expected_running);
        assert_eq!(self.view.queued.len(), total_queued);
        for pair in self.view.running.windows(2) {
            assert!(pair[0].info.op <= pair[1].info.op);
        }
        for (listed, entry) in self
            .view
            .queued
            .iter()
            .zip(self.scheduler.queue().global_iter())
        {
            let op = self
                .scheduler
                .operations()
                .get(entry.key)
                .expect("queued op");
            assert_eq!(listed.info.op, op.name.as_str());
            assert_eq!(listed.info.priority, op.priority);
        }
    }

    /// The actions the listing reports as running: every active operation on a worker, including
    /// the ones whose process exited and whose outputs are uploading.
    pub(crate) fn count_listed_running(&self) -> usize {
        self.scheduler
            .attempts()
            .active_operations()
            .filter(|&(op_key, att_key)| {
                self.scheduler.attempts().get(att_key).is_some()
                    && self
                        .scheduler
                        .operations()
                        .get(op_key)
                        .is_some_and(|op| op.stage == OperationStage::Running)
            })
            .count()
    }

    pub(crate) fn count_executing(&self) -> usize {
        self.scheduler
            .attempts()
            .active_operations()
            .filter(|&(op_key, att_key)| {
                self.scheduler
                    .attempts()
                    .get(att_key)
                    .is_some_and(|a| a.phase != AttemptPhase::Executed)
                    && self
                        .scheduler
                        .operations()
                        .get(op_key)
                        .is_some_and(|op| op.stage == OperationStage::Running)
            })
            .count()
    }

    pub(crate) fn prepare_quiescence_workers(&mut self) -> Vec<WorkerKey> {
        let now = self.now();
        for (fleet_idx, inst) in self.instances.clone() {
            let fleet = self.fleet_name(fleet_idx);
            self.capture_pre_workers();
            self.effects.clear();
            let _ = self
                .scheduler
                .set_draining(now, &fleet, &inst, false, &mut self.effects);
            self.verify_effects("quiesce_uncordon", true);
        }
        // One drain worker per fleet and rootfs identity, so every pinned action can finish.
        let identities: &[&str] = if self.vary_capacity {
            &["host:sim", "host:old", "host:next"]
        } else {
            &["host:sim"]
        };
        let mut drain_workers = Vec::new();
        for fleet_idx in 0..self.catalog.len() {
            for identity in identities {
                self.next_inst_seq += 1;
                let inst = Arc::new(
                    InstanceId::try_new(format!("i-drain-f{fleet_idx}-{}", self.next_inst_seq))
                        .expect("valid instance"),
                );
                let mut reg = self.make_worker_reg(fleet_idx, inst, false, false, None);
                reg.environment = Some(identity.parse().expect("valid env"));
                if let Ok(wk) = self.register_worker(reg) {
                    drain_workers.push(wk);
                }
            }
        }
        drain_workers
    }

    pub(crate) fn run_to_quiescence(&mut self) {
        let drain_workers = self.prepare_quiescence_workers();
        let mut last_keepalive_ms = self.tick_ms;

        for iter in 0..2_000 {
            self.step += 1;
            if self.scheduler.queue().is_empty() && self.scheduler.attempts().is_empty() {
                break;
            }
            if self.tick_ms.saturating_sub(last_keepalive_ms) >= 4_000 {
                last_keepalive_ms = self.tick_ms;
                for &wk in &drain_workers {
                    if self.scheduler.workers().get(wk).is_some() {
                        self.deliver_worker_event(
                            wk,
                            WorkerEvent::KeepAlive {
                                cache: None,
                                memory_capacity: None,
                                load: None,
                                inflight: Vec::new(),
                            },
                            "quiesce_keepalive",
                            false,
                        );
                    }
                }
            }

            let attempts: Vec<(WorkerKey, AttemptId, AttemptPhase)> = self
                .scheduler
                .attempts()
                .iter()
                .map(|(_, a)| (a.worker, a.id.clone(), a.phase))
                .collect();

            if !attempts.is_empty() {
                self.advance_clock(100, false);
                for (worker, attempt_id, phase) in attempts {
                    if self.scheduler.workers().get(worker).is_none() {
                        continue;
                    }
                    let event = quiesce_event_for(phase, attempt_id, self.wall_ms);
                    self.deliver_worker_event(worker, event, "quiesce_progress", false);
                }
                self.check_invariants("quiesce_tick");
            } else if let Some(deadline) = self.scheduler.next_deadline() {
                self.advance_to_tick(deadline);
                self.action_timer_sweep();
            } else {
                panic!(
                    "seed={} iter={iter}: stuck with {} queued ops",
                    self.seed,
                    self.scheduler.queue().len()
                );
            }
        }

        self.assert_quiesced_and_drain_timers();
    }

    pub(crate) fn advance_to_tick(&mut self, deadline: Tick) {
        let target_ms = u64::try_from(deadline.saturating_duration_since(Tick::ORIGIN).as_millis())
            .expect("fits u64");
        if target_ms > self.tick_ms {
            self.advance_clock(target_ms - self.tick_ms, false);
        }
    }

    pub(crate) fn assert_quiesced_and_drain_timers(&mut self) {
        assert!(self.scheduler.queue().is_empty());
        assert!(self.scheduler.attempts().is_empty());

        for (_, w) in self.scheduler.workers().workers_sorted() {
            assert_eq!(w.ledger.reserved(), ActionResources::default());
            assert_eq!(w.inflight_attempts, 0);
            assert_eq!(w.gate_running, 0);
        }

        for &op_key in &self.admitted_ops {
            if let Some(op) = self.scheduler.operations().get(op_key) {
                assert!(op.stage.is_terminal());
            }
            assert!(
                self.terminal_events.contains_key(&op_key),
                "every admitted operation must notify actor cleanup before removal"
            );
        }

        for _ in 0..500 {
            let Some(deadline) = self.scheduler.next_deadline() else {
                break;
            };
            self.advance_to_tick(deadline);
            self.action_timer_sweep();
        }
        assert_eq!(self.scheduler.next_deadline(), None);
        assert_eq!(self.scheduler.workers().worker_count(), 0);
        self.check_full("quiesced");
    }
}

pub(crate) fn quiesce_event_for(
    phase: AttemptPhase,
    attempt_id: AttemptId,
    wall_ms: u64,
) -> WorkerEvent {
    match phase {
        AttemptPhase::Offered => WorkerEvent::Accept { attempt_id },
        AttemptPhase::Running => WorkerEvent::Executed(WorkerExecuted {
            attempt_id,
            usage: AttemptUsage {
                cpu_pressure: None,
                io_pressure: None,
                cpu_starved: false,
                peak_memory: Some(Bytes::gib(1)),
                peak_disk: Some(Bytes::gib(1)),
                cpu_time: Some(Duration::from_secs(1)),
                wall_time: Duration::from_secs(1),
                oom_kills: 0,
            },
            termination: Termination::Exited,
            side_channel_memory_failure: false,
        }),
        AttemptPhase::Executed => WorkerEvent::Completed(WorkerCompleted {
            attempt_id,
            status: CompletionStatus::Ok,
            execution_timestamps: Some((
                Timestamp::from_unix_millis(wall_ms.saturating_sub(1_000)),
                Timestamp::from_unix_millis(wall_ms),
            )),
        }),
    }
}

pub(crate) fn verify_exact_qos_weight(
    priority: i32,
    reserved_cpu_millicores: u64,
    actual: CpuWeight,
    seed: u64,
    step: usize,
) {
    let per_core = if priority >= 200 {
        1_000_u64
    } else if priority >= 100 {
        100_u64
    } else {
        20_u64
    };
    let cores = if reserved_cpu_millicores == 0 {
        1
    } else {
        reserved_cpu_millicores.div_ceil(1_000)
    };
    let expected_raw =
        u32::try_from(per_core.saturating_mul(cores).clamp(1, 10_000)).unwrap_or(10_000);
    assert_eq!(
        actual.get(),
        expected_raw,
        "seed={seed} step={step}: priority {priority} ({reserved_cpu_millicores}m) mapped to {}, expected {expected_raw}",
        actual.get()
    );
}

pub(crate) fn expected_best_worker(
    pre: &HashMap<WorkerKey, WorkerPreState>,
    pin: &ActionEnvironment,
    candidates: FleetSet,
    reservation: ActionResources,
    entry: QueueKey,
    higher_tier_passes: bool,
    held: impl Fn(usize, WorkerKey) -> Option<QueueKey>,
) -> Option<WorkerKey> {
    for fleet in candidates {
        let mut best: Option<(WorkerKey, &WorkerPreState, bool)> = None;
        for (&key, state) in pre {
            if state.fleet != fleet || !state.available || state.environment.as_ref() != Some(pin) {
                continue;
            }
            let other = held(fleet, key).filter(|&head| head != entry);
            if other.is_some_and(|head| {
                let (tier, held_tier) = (
                    PriorityTier::from_priority(entry.priority.0),
                    PriorityTier::from_priority(head.priority.0),
                );
                tier <= held_tier || !higher_tier_passes
            }) {
                continue;
            }
            if reservation.cpu_millicores > state.free.cpu_millicores
                || reservation.memory > state.free.memory
                || reservation.disk > state.free.disk
            {
                continue;
            }
            match best {
                None => best = Some((key, state, other.is_some())),
                Some((_, cur, current_held)) => {
                    let ord = other
                        .is_some()
                        .cmp(&current_held)
                        .then_with(|| {
                            cmp_reserved_cpu_fraction(
                                state.reserved_cpu,
                                state.capacity_cpu,
                                cur.reserved_cpu,
                                cur.capacity_cpu,
                            )
                        })
                        .then_with(|| state.gate_running.cmp(&cur.gate_running))
                        .then_with(|| state.last_assigned_seq.cmp(&cur.last_assigned_seq))
                        .then_with(|| state.id.cmp(&cur.id));
                    if ord == Ordering::Less {
                        best = Some((key, state, other.is_some()));
                    }
                }
            }
        }
        if let Some((winner, _, _)) = best {
            return Some(winner);
        }
    }
    None
}

pub(crate) fn simple_request(
    name: &str,
    digest: &[u8],
    priority: i32,
    skip_cache: bool,
    target: Option<TargetLabel>,
    mnemonic: Option<Mnemonic>,
) -> AdmissionRequest {
    AdmissionRequest {
        name: OperationName::try_new(name).expect("op"),
        action_digest: Digest::from_bytes(digest),
        command_digest: format!("cmd-{name}"),
        platform_properties: [
            (property::ISA.to_owned(), "x86-64".to_owned()),
            (
                property::ACTION_ENVIRONMENT.to_owned(),
                "host:sim".to_owned(),
            ),
        ]
        .into_iter()
        .collect(),
        skip_cache_lookup: skip_cache,
        do_not_cache: false,
        source: SourceId::from_identity_str("ci:gate"),
        build: None,
        target,
        mnemonic,
        priority,
        initial_watchers: 1,
    }
}

pub(crate) fn headroom_request(name: &str, priority: i32, memory_gib: u64) -> AdmissionRequest {
    let mut req = simple_request(name, name.as_bytes(), priority, false, None, None);
    req.platform_properties.insert(
        property::MEMORY_KB.to_owned(),
        (memory_gib * 1024 * 1024).to_string(),
    );
    req
}

pub(crate) fn headroom_catalog() -> FleetCatalog {
    FleetCatalog::try_new(vec![FleetProperties::new(
        &FleetName::try_new("workers").expect("fleet"),
        Isa::X86_64,
        &"bwrap",
        &"host:sim".parse().expect("env"),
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

pub(crate) fn headroom_policy(seed: u64) -> SchedulerPolicy {
    let mut policy = sim_policy(seed);
    policy.worker_timeout = Duration::from_mins(5);
    policy.attempt_budget = Duration::from_mins(5);
    policy.dispatch_ack_timeout = Duration::from_mins(5);
    policy.client_action_timeout = Duration::from_mins(5);
    policy
}

pub(crate) fn occupied_headroom_fleet() -> (Sim, Vec<(WorkerKey, AttemptId)>) {
    let mut sim = Sim::new(92, headroom_catalog(), headroom_policy(92));
    let blockers = occupy_headroom_workers(&mut sim, "i-aged", 3);
    (sim, blockers)
}

/// Registers `count` workers and runs a 32 GiB Background blocker on each.
pub(crate) fn occupy_headroom_workers(
    sim: &mut Sim,
    instance_prefix: &str,
    count: usize,
) -> Vec<(WorkerKey, AttemptId)> {
    for index in 0..count {
        sim.register_new_worker(
            0,
            Arc::new(InstanceId::try_new(format!("{instance_prefix}-{index}")).expect("instance")),
            false,
            false,
            None,
        )
        .expect("worker");
    }
    let mut blockers = Vec::new();
    for index in 0..count {
        let name = format!("operations/blocker-{index}");
        let key = sim
            .execute_request(headroom_request(&name, 10, 32))
            .expect("blocker");
        let attempts = sim.scheduler.attempts();
        let attempt = attempts
            .get(attempts.active_for_operation(key).expect("active blocker"))
            .expect("blocker attempt");
        blockers.push((attempt.worker, attempt.id.clone()));
    }
    blockers
}

pub(crate) fn running_attempt(sim: &Sim, operation: OperationKey) -> (WorkerKey, AttemptId) {
    let attempts = sim.scheduler.attempts();
    let attempt = attempts
        .get(attempts.active_for_operation(operation).expect("running"))
        .expect("attempt");
    (attempt.worker, attempt.id.clone())
}

pub(crate) fn release_compute(sim: &mut Sim, worker: WorkerKey, attempt_id: AttemptId) {
    sim.deliver_worker_event(
        worker,
        WorkerEvent::Executed(WorkerExecuted {
            attempt_id,
            usage: AttemptUsage::default(),
            termination: Termination::Exited,
            side_channel_memory_failure: false,
        }),
        "headroom drain progress",
        true,
    );
}

/// Minutes until each worker's last filler finishes. Placement ranking prefers worker 0,
/// which drains last; workers 7, 3 and 9 drain first.
pub(crate) const DRAIN_MINUTES: [u64; 13] = [22, 14, 19, 9, 16, 12, 20, 7, 17, 11, 21, 15, 18];
pub(crate) const DRAIN_FILLERS: u64 = 5;
pub(crate) const DRAIN_FILLER_CORES: u64 = 3;
pub(crate) const DRAIN_BACKLOG: usize = 300;
pub(crate) const SHORT_BACKLOG_MS: u64 = 120_000;
pub(crate) const LONG_BACKLOG_MS: u64 = 1_800_000;
pub(crate) const HEAD_MILLICORES: u64 = 13_984;

pub(crate) const DRAIN_SEED: u64 = 97;
pub(crate) const MIXED_HEADS: usize = 3;
pub(crate) const SHARDS: usize = 24;
pub(crate) const SHARD_MS: u64 = 600_000;
pub(crate) const MIXED_ROUNDS: usize = 40;
pub(crate) const COMPILES_PER_TEST: usize = 6;
pub(crate) const COMPILE_MS: u64 = 60_000;
pub(crate) const LINK_MS: u64 = 120_000;
/// Completions in the mixed scenario land up to 20% early or late.
pub(crate) const MIXED_JITTER_PERMILLE: u64 = 200;
pub(crate) const TEST_MS: u64 = 300_000;

/// The learned runtimes of the mixed scenario's Interactive compiles, links and tests.
pub(crate) fn interactive_history() -> [(String, &'static str, u64); 3] {
    [
        ("//mixed:compile".to_owned(), "Compile", COMPILE_MS),
        ("//mixed:link".to_owned(), "Link", LINK_MS),
        ("//mixed:test".to_owned(), "Test", TEST_MS),
    ]
}

/// Every filler's learned runtime.
pub(crate) fn filler_history() -> Vec<(String, &'static str, u64)> {
    let mut history = Vec::new();
    for worker in 0..DRAIN_MINUTES.len() {
        for slot in 1..=DRAIN_FILLERS {
            history.push((filler_target(worker, slot), "Fill", filler_ms(worker, slot)));
        }
    }
    history
}

/// Filler `slot` (1-based) on `worker` ends at that share of the worker's drain time.
pub(crate) fn filler_ms(worker: usize, slot: u64) -> u64 {
    DRAIN_MINUTES[worker] * 60_000 * slot / DRAIN_FILLERS
}

pub(crate) fn filler_target(worker: usize, slot: u64) -> String {
    format!("//drain:fill-{worker}-{slot}")
}

/// Workers in the order their fillers drain.
pub(crate) fn drain_order() -> Vec<usize> {
    let mut order: Vec<usize> = (0..DRAIN_MINUTES.len()).collect();
    order.sort_by_key(|&worker| DRAIN_MINUTES[worker]);
    order
}

/// Whether `op` could start draining `worker` for a hold: the worker accepts assignments,
/// a single-use one has not started its action, it has no disk hold, it serves `op`'s fleet
/// and rootfs pin, and empty it fits `op`.
pub(crate) fn drainable(worker: &Worker, op: &Operation) -> bool {
    let capacity = worker.ledger.capacity();
    !worker.drain().blocks_assignment()
        && (!worker.is_single_use()
            || (!worker.is_single_use_exhausted() && worker.inflight_attempts == 0))
        && !worker.has_disk_hold()
        && op.candidates.contains(worker.fleet)
        && worker.environment() == Some(&op.environment)
        && op.reservation.cpu_millicores <= capacity.cpu_millicores
        && op.reservation.memory <= capacity.memory
        && op.reservation.disk <= capacity.disk
}

/// Whether `op` could be placed on `worker` now, holds aside: the worker accepts work, serves
/// `op`'s fleet and rootfs pin, has a free slot and no disk hold, and its free capacity fits
/// `op`.
pub(crate) fn fits_now(worker: &Worker, op: &Operation) -> bool {
    let free = worker.ledger.free();
    worker.is_available_for_dispatch()
        && op.candidates.contains(worker.fleet)
        && worker.environment() == Some(&op.environment)
        && op.reservation.cpu_millicores <= free.cpu_millicores
        && op.reservation.memory <= free.memory
        && op.reservation.disk <= free.disk
}

pub(crate) fn origin_ms(tick: Tick) -> u64 {
    u64::try_from(tick.saturating_duration_since(Tick::ORIGIN).as_millis()).expect("fits u64")
}

pub(crate) fn drain_request(
    name: &str,
    target: &str,
    mnemonic: &str,
    priority: i32,
    cpu: (&str, u64),
) -> AdmissionRequest {
    let mut request = simple_request(
        name,
        name.as_bytes(),
        priority,
        false,
        Some(TargetLabel::try_new(target).expect("target")),
        Some(Mnemonic::try_new(mnemonic).expect("mnemonic")),
    );
    let (property, value) = cpu;
    request
        .platform_properties
        .insert(property.to_owned(), value.to_string());
    request
}

pub(crate) struct Finish {
    pub(crate) at_ms: u64,
    pub(crate) worker: WorkerKey,
    pub(crate) attempt_id: AttemptId,
    pub(crate) operation: OperationKey,
}

/// 15-core workers whose attempts are acknowledged in the step that dispatches them and
/// complete at a chosen runtime, with the free CPU each leaves idle while other work waits.
pub(crate) struct DrainFleet {
    pub(crate) sim: Sim,
    pub(crate) workers: Vec<WorkerKey>,
    pub(crate) heads: Vec<OperationKey>,
    /// Worker and time each operation was first dispatched to.
    pub(crate) starts: HashMap<OperationKey, (WorkerKey, u64)>,
    /// The tier and time of every first dispatch, in order.
    pub(crate) dispatches: Vec<(PriorityTier, u64)>,
    /// When each operation was submitted.
    pub(crate) submitted: HashMap<OperationKey, u64>,
    /// Completions land up to this many permille early or late, drawn from `jitter`.
    pub(crate) jitter_permille: u64,
    /// The fleet's own stream for completion jitter, seeded like the simulation but apart
    /// from it, so draws the scheduler or harness make never shift a seed's completions.
    pub(crate) jitter: Rng,
    /// The 8-core Interactive tests of the mixed scenario, in submission order.
    pub(crate) tests: Vec<OperationKey>,
    /// Every Interactive compile, link and test, with the cores it reserves.
    pub(crate) interactive: Vec<(OperationKey, u64)>,
    /// When each operation's attempt completed.
    pub(crate) ended: HashMap<OperationKey, u64>,
    pub(crate) runtimes: HashMap<OperationKey, u64>,
    pub(crate) finishes: Vec<Finish>,
    /// Free millicore-ms per worker while one of `heads` pins it and other work waits.
    pub(crate) held_idle: Vec<u128>,
    /// Free millicore-ms on workers neither pinned for nor running one of `heads`, while
    /// other work waits.
    pub(crate) other_idle: u128,
    /// Free millicore-ms on every worker while anything is queued.
    pub(crate) fleet_idle: u128,
    pub(crate) started_ms: u64,
}

impl DrainFleet {
    /// An empty fleet that learned each `(target, mnemonic, runtime_ms)` from enough
    /// identical samples to grant speculation.
    pub(crate) fn with_history(history: &[(String, &str, u64)]) -> Self {
        Self::seeded(DRAIN_SEED, history)
    }

    /// [`Self::with_history`] drawing from the RNG seeded with `seed`.
    pub(crate) fn seeded(seed: u64, history: &[(String, &str, u64)]) -> Self {
        let catalog = headroom_catalog();
        let mut policy = sim_policy(seed);
        policy.worker_timeout = Duration::from_hours(2);
        policy.attempt_budget = Duration::from_hours(1);
        policy.dispatch_ack_timeout = Duration::from_mins(5);
        policy.client_action_timeout = Duration::from_hours(2);
        let samples = policy.actions.headroom.min_backfill_samples.get();
        let mut learned =
            Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("learned");
        let durations = learned.histories_mut().durations_mut();
        let wall = Timestamp::from_unix_millis(INITIAL_WALL_MS);
        for (target, mnemonic, runtime_ms) in history {
            for _ in 0..samples {
                durations.record(target, mnemonic, *runtime_ms, wall);
            }
        }
        let sim = Sim::with_learned(seed, catalog, policy, learned);
        let started_ms = sim.tick_ms;
        Self {
            sim,
            workers: Vec::new(),
            heads: Vec::new(),
            starts: HashMap::new(),
            submitted: HashMap::new(),
            dispatches: Vec::new(),
            jitter_permille: 0,
            jitter: Rng::from_seed(seed),
            tests: Vec::new(),
            interactive: Vec::new(),
            ended: HashMap::new(),
            runtimes: HashMap::new(),
            finishes: Vec::new(),
            held_idle: Vec::new(),
            other_idle: 0,
            fleet_idle: 0,
            started_ms,
        }
    }

    /// The `gang#97` shape: 13 saturated 15-core workers whose 3-core fillers end at learned,
    /// staggered times, `heads` Gate heads reserving 13,984m, then a Background backlog of
    /// `backlog_ms` actions that refills every freed slot.
    pub(crate) fn saturated(heads: usize, backlog_ms: u64) -> Self {
        let mut history = filler_history();
        history.push(("//drain:backlog".to_owned(), "Backlog", backlog_ms));
        let mut fleet = Self::with_history(&history);
        fleet.fill_workers();
        for index in 0..heads {
            fleet.submit_head(&format!("operations/head-{index}"));
        }
        for index in 0..DRAIN_BACKLOG {
            let request = drain_request(
                &format!("operations/backlog-{index}"),
                "//drain:backlog",
                "Backlog",
                10,
                (property::CPU_COUNT, DRAIN_FILLER_CORES),
            );
            fleet.submit(request, backlog_ms);
        }
        fleet
    }

    /// Mixed sizes on the saturated fleet: three Gate heads reserving 13,984m, then an
    /// Interactive backlog of rounds of six 1-core compiles, one 4-core link and one 8-core
    /// test, completing with jitter drawn from `seed`.
    pub(crate) fn mixed(seed: u64) -> Self {
        let mut history = filler_history();
        history.extend(interactive_history());
        let mut fleet = Self::seeded(seed, &history);
        fleet.jitter_permille = MIXED_JITTER_PERMILLE;
        fleet.fill_workers();
        for index in 0..MIXED_HEADS {
            fleet.submit_head(&format!("operations/head-{index}"));
        }
        fleet.submit_interactive_rounds();
        fleet
    }

    /// Queues `MIXED_ROUNDS` Interactive rounds of six 1-core compiles, one 4-core link and one
    /// 8-core test.
    pub(crate) fn submit_interactive_rounds(&mut self) {
        let shapes = [
            ("compile", "Compile", 1, COMPILE_MS, COMPILES_PER_TEST),
            ("link", "Link", 4, LINK_MS, 1),
            ("test", "Test", 8, TEST_MS, 1),
        ];
        for round in 0..MIXED_ROUNDS {
            for (name, mnemonic, cores, runtime_ms, count) in shapes {
                for index in 0..count {
                    let request = drain_request(
                        &format!("operations/{name}-{round}-{index}"),
                        &format!("//mixed:{name}"),
                        mnemonic,
                        100,
                        (property::CPU_COUNT, cores),
                    );
                    let operation = self.submit(request, runtime_ms);
                    self.interactive.push((operation, cores));
                    if name == "test" {
                        self.tests.push(operation);
                    }
                }
            }
        }
    }

    /// Core-seconds of learned runtime that `operations` completed by `until_ms`.
    pub(crate) fn completed_core_s(
        &self,
        operations: &[(OperationKey, u64)],
        until_ms: u64,
    ) -> u64 {
        operations
            .iter()
            .filter(|(operation, _)| self.ended.get(operation).is_some_and(|&at| at <= until_ms))
            .map(|(operation, cores)| cores * self.runtimes[operation] / 1_000)
            .sum()
    }

    /// How many Interactive and how many Gate actions were first dispatched in `window_ms`.
    pub(crate) fn dispatches_between(
        &self,
        window_ms: std::ops::RangeInclusive<u64>,
    ) -> (u64, u64) {
        let count = |tier| {
            self.dispatches
                .iter()
                .filter(|&&(dispatched, at)| dispatched == tier && window_ms.contains(&at))
                .count() as u64
        };
        (count(PriorityTier::Interactive), count(PriorityTier::Gate))
    }

    /// Milliseconds each of `operations` waited between submission and first dispatch.
    pub(crate) fn waits_ms(&self, operations: &[OperationKey]) -> Vec<u64> {
        operations
            .iter()
            .map(|operation| {
                let (_, started_ms) = self.starts[operation];
                started_ms - self.submitted[operation]
            })
            .collect()
    }

    /// A cohort of `SHARDS` whole-worker Gate shards learned at 600 s on the saturated fleet,
    /// then a placeable Gate backlog of 3-core actions that refills every freed slot.
    pub(crate) fn shards() -> Self {
        Self::shard_cohort(false)
    }

    /// [`Self::shards`], with the Interactive rounds of the mixed scenario queued behind the
    /// Gate backlog when `interactive`.
    pub(crate) fn shard_cohort(interactive: bool) -> Self {
        let mut history = filler_history();
        history.extend(interactive_history());
        history.push(("//drain:shard".to_owned(), "Shard", SHARD_MS));
        history.push((
            "//drain:gate-backlog".to_owned(),
            "Backlog",
            SHORT_BACKLOG_MS,
        ));
        let mut fleet = Self::with_history(&history);
        fleet.fill_workers();
        for index in 0..SHARDS {
            let request = drain_request(
                &format!("operations/shard-{index}"),
                "//drain:shard",
                "Shard",
                200,
                (property::CPU_MILLICORES, HEAD_MILLICORES),
            );
            fleet.submit_head_request(request, SHARD_MS);
        }
        for index in 0..DRAIN_BACKLOG {
            let request = drain_request(
                &format!("operations/gate-backlog-{index}"),
                "//drain:gate-backlog",
                "Backlog",
                200,
                (property::CPU_COUNT, DRAIN_FILLER_CORES),
            );
            fleet.submit(request, SHORT_BACKLOG_MS);
        }
        if interactive {
            fleet.submit_interactive_rounds();
        }
        fleet
    }

    /// Registers the 13 workers and saturates each with fillers that drain at `DRAIN_MINUTES`.
    pub(crate) fn fill_workers(&mut self) {
        for worker in 0..DRAIN_MINUTES.len() {
            let key = self.add_worker();
            for slot in 1..=DRAIN_FILLERS {
                let request = drain_request(
                    &format!("operations/fill-{worker}-{slot}"),
                    &filler_target(worker, slot),
                    "Fill",
                    10,
                    (property::CPU_COUNT, DRAIN_FILLER_CORES),
                );
                let filler = self.submit(request, filler_ms(worker, slot));
                assert_eq!(running_attempt(&self.sim, filler).0, key);
            }
        }
    }

    pub(crate) fn add_worker(&mut self) -> WorkerKey {
        let instance =
            InstanceId::try_new(format!("i-fit-{}", self.workers.len())).expect("instance");
        let key = self
            .sim
            .register_new_worker(0, Arc::new(instance), false, false, None)
            .expect("worker");
        self.workers.push(key);
        self.held_idle.push(0);
        key
    }

    /// Queues a Gate head reserving 13,984m that runs for half an hour once started.
    pub(crate) fn submit_head(&mut self, name: &str) -> OperationKey {
        self.submit_head_with(name, 200, (property::CPU_MILLICORES, HEAD_MILLICORES))
    }

    /// Queues a head of `priority` and CPU reservation `cpu` that runs half an hour.
    pub(crate) fn submit_head_with(
        &mut self,
        name: &str,
        priority: i32,
        cpu: (&str, u64),
    ) -> OperationKey {
        let request = drain_request(name, "//drain:head", "Head", priority, cpu);
        self.submit_head_request(request, LONG_BACKLOG_MS)
    }

    /// Queues `request` as a tracked head that runs `runtime_ms` once started.
    pub(crate) fn submit_head_request(
        &mut self,
        request: AdmissionRequest,
        runtime_ms: u64,
    ) -> OperationKey {
        let head = self.sim.execute_request(request).expect("admitted");
        self.submitted.insert(head, self.sim.tick_ms);
        self.runtimes.insert(head, runtime_ms);
        self.heads.push(head);
        self.accept_assignments();
        head
    }

    pub(crate) fn submit(&mut self, request: AdmissionRequest, runtime_ms: u64) -> OperationKey {
        let operation = self.sim.execute_request(request).expect("admitted");
        self.submitted.entry(operation).or_insert(self.sim.tick_ms);
        self.runtimes.insert(operation, runtime_ms);
        self.accept_assignments();
        operation
    }

    /// Acknowledges every assignment of the last step and schedules its completion.
    pub(crate) fn accept_assignments(&mut self) {
        let mut assigned = Vec::new();
        loop {
            for effect in &self.sim.effects {
                if let Effect::AssignWorker {
                    worker,
                    attempt_id,
                    operation,
                    ..
                } = effect
                {
                    assigned.push((*worker, attempt_id.clone(), *operation));
                }
            }
            let Some((worker, attempt_id, operation)) = assigned.pop() else {
                return;
            };
            let accept = WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            };
            self.sim
                .deliver_worker_event(worker, accept, "drain accept", true);
            if let Entry::Vacant(start) = self.starts.entry(operation) {
                start.insert((worker, self.sim.tick_ms));
                let priority = self
                    .sim
                    .scheduler
                    .operations()
                    .get(operation)
                    .map_or(0, |op| op.priority);
                self.dispatches
                    .push((PriorityTier::from_priority(priority), self.sim.tick_ms));
            }
            let runtime_ms = self.runtimes[&operation];
            let jitter = self.jitter_permille;
            let scaled_ms = if jitter == 0 {
                runtime_ms
            } else {
                let permille = 1_000 - jitter + self.jitter.range_u64(0, 2 * jitter);
                runtime_ms * permille / 1_000
            };
            self.finishes.push(Finish {
                at_ms: self.sim.tick_ms + scaled_ms,
                worker,
                attempt_id,
                operation,
            });
        }
    }

    /// Plays completions, then scheduler timers due at the same instant, up to `until_ms`.
    pub(crate) fn run_until(&mut self, until_ms: u64) {
        loop {
            let now_ms = self.sim.tick_ms;
            let finish = self.finishes.iter().map(|finish| finish.at_ms).min();
            let timer = self.sim.scheduler.next_deadline().map(origin_ms);
            let next = finish
                .into_iter()
                .chain(timer)
                .min()
                .map(|at| at.max(now_ms))
                .filter(|&at| at <= until_ms);
            self.integrate_idle(next.unwrap_or(until_ms));
            let Some(at) = next else {
                return;
            };
            if finish.is_none_or(|finish| finish > at) {
                self.sim.action_timer_sweep();
                self.accept_assignments();
                continue;
            }
            let index = self
                .finishes
                .iter()
                .position(|finish| finish.at_ms == at)
                .expect("due completion");
            let Finish {
                worker,
                attempt_id,
                operation,
                ..
            } = self.finishes.swap_remove(index);
            self.ended.insert(operation, at);
            let executed = WorkerEvent::Executed(WorkerExecuted {
                attempt_id: attempt_id.clone(),
                usage: AttemptUsage::default(),
                termination: Termination::Exited,
                side_channel_memory_failure: false,
            });
            self.sim
                .deliver_worker_event(worker, executed, "drain executed", true);
            self.accept_assignments();
            let completed = WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            });
            self.sim
                .deliver_worker_event(worker, completed, "drain completed", true);
            self.accept_assignments();
        }
    }

    /// Charges each worker's free CPU up to `to_ms` while work other than the heads waits.
    pub(crate) fn integrate_idle(&mut self, to_ms: u64) {
        let elapsed = to_ms - self.sim.tick_ms;
        if !self.sim.scheduler.queue().is_empty() {
            for &key in &self.workers {
                let ledger = &self
                    .sim
                    .scheduler
                    .workers()
                    .get(key)
                    .expect("worker")
                    .ledger;
                let free = ledger.capacity().cpu_millicores - ledger.reserved().cpu_millicores;
                self.fleet_idle += u128::from(free) * u128::from(elapsed);
            }
        }
        if self.backlog_waits() {
            for index in 0..self.workers.len() {
                let key = self.workers[index];
                let ledger = &self
                    .sim
                    .scheduler
                    .workers()
                    .get(key)
                    .expect("worker")
                    .ledger;
                let free = ledger.capacity().cpu_millicores - ledger.reserved().cpu_millicores;
                let idle = u128::from(free) * u128::from(elapsed);
                if self.pins_for_head(key) {
                    self.held_idle[index] += idle;
                } else if !self.runs_head(key) {
                    self.other_idle += idle;
                }
            }
        }
        self.sim.advance_clock(elapsed, false);
    }

    pub(crate) fn pins_for_head(&self, worker: WorkerKey) -> bool {
        self.sim
            .scheduler
            .queue()
            .headrooms(0)
            .any(|(head, pinned)| pinned == worker && self.heads.contains(&head.key))
    }

    pub(crate) fn runs_head(&self, worker: WorkerKey) -> bool {
        let attempts = self.sim.scheduler.attempts();
        self.heads.iter().any(|&head| {
            attempts
                .active_for_operation(head)
                .and_then(|attempt| attempts.get(attempt))
                .is_some_and(|attempt| attempt.worker == worker)
        })
    }

    pub(crate) fn backlog_waits(&self) -> bool {
        let queued_heads = self
            .heads
            .iter()
            .filter(|&&head| {
                self.sim
                    .scheduler
                    .operations()
                    .get(head)
                    .is_some_and(|op| op.stage == OperationStage::Queued)
            })
            .count();
        self.sim.scheduler.queue().len() > queued_heads
    }

    pub(crate) fn pinned(&self, head: OperationKey) -> Option<WorkerKey> {
        self.sim
            .scheduler
            .queue()
            .headrooms(0)
            .find_map(|(holder, worker)| (holder.key == head).then_some(worker))
    }

    /// The worker `head` started on and when.
    pub(crate) fn head_start(&self, head: OperationKey) -> Option<(WorkerKey, u64)> {
        self.starts.get(&head).copied()
    }
}

pub(crate) fn easy_fixture(learned_short_job: bool) -> (Sim, WorkerKey, OperationKey, AttemptId) {
    easy_fixture_with_policy(learned_short_job, 200, Duration::from_secs(20))
}

pub(crate) fn easy_fixture_with_policy(
    learned_short_job: bool,
    head_priority: i32,
    completion_timeout: Duration,
) -> (Sim, WorkerKey, OperationKey, AttemptId) {
    easy_fixture_with_timeouts(
        learned_short_job,
        head_priority,
        completion_timeout,
        Duration::from_mins(5),
    )
}

pub(crate) fn easy_fixture_with_timeouts(
    learned_short_job: bool,
    head_priority: i32,
    completion_timeout: Duration,
    ack_timeout: Duration,
) -> (Sim, WorkerKey, OperationKey, AttemptId) {
    let catalog = headroom_catalog();
    let mut policy = sim_policy(125);
    policy.completion_timeout = completion_timeout;
    policy.worker_timeout = Duration::from_mins(5);
    policy.attempt_budget = Duration::from_mins(1);
    policy.dispatch_ack_timeout = ack_timeout;
    policy.client_action_timeout = Duration::from_mins(5);
    let mut learned =
        Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("learned");
    let durations = learned.histories_mut().durations_mut();
    let wall = Timestamp::from_unix_millis(INITIAL_WALL_MS);
    durations.record("", "OriginalBlocker", 12_000, wall);
    for _ in 0..5 {
        durations.record("//easy:cell", "LongBackfill", 20_000, wall);
        if learned_short_job {
            durations.record("//easy:cell", "ShortBackfill", 2_000, wall);
        }
    }
    // Mean 1.6 s with a 4 s tail: once late, expected by its p90 bound of 4.095 s.
    for runtime_ms in [1_000, 1_000, 1_000, 1_000, 4_000] {
        durations.record("//easy:cell", "Quick", runtime_ms, wall);
    }
    let mut sim = Sim::with_learned(125, catalog, policy, learned);
    let worker = sim
        .register_new_worker(
            0,
            Arc::new(InstanceId::try_new("i-easy").expect("instance")),
            false,
            false,
            None,
        )
        .expect("singleton worker");
    let mut original = headroom_request("operations/original-blocker", 10, 32);
    original.mnemonic = Some(Mnemonic::try_new("OriginalBlocker").expect("mnemonic"));
    let blocker = sim.execute_request(original).expect("blocker");
    let (_, blocker) = running_attempt(&sim, blocker);
    let head = sim
        .execute_request(headroom_request("operations/easy-head", head_priority, 60))
        .expect("held head");
    assert_eq!(sim.scheduler.queue().headroom(0).expect("hold").0.key, head);
    (sim, worker, head, blocker)
}

pub(crate) fn backfill_request(
    name: &str,
    mnemonic: &str,
    priority: i32,
    memory_gib: u64,
) -> AdmissionRequest {
    let mut request = headroom_request(name, priority, memory_gib);
    request.target = Some(TargetLabel::try_new("//easy:cell").expect("target"));
    request.mnemonic = Some(Mnemonic::try_new(mnemonic).expect("mnemonic"));
    request
}

pub(crate) fn submit_backfill(
    sim: &mut Sim,
    name: &str,
    mnemonic: &str,
    priority: i32,
) -> OperationKey {
    let request = backfill_request(name, mnemonic, priority, 8);
    let eligible_holder = sim
        .scheduler
        .queue()
        .headroom(0)
        .is_some_and(|(head, worker)| {
            let holder = sim.scheduler.operations().get(head.key).expect("holder");
            let worker = sim.scheduler.workers().get(worker).expect("worker");
            gang_scheduler::is_eligible(worker, holder)
        });
    sim.effects.clear();
    let operation = sim
        .scheduler
        .execute(sim.now(), request, &mut sim.effects)
        .expect("candidate");
    sim.inc.dirty.ops.insert(operation);
    sim.seed_from_effects();
    assert!(!eligible_holder || !sim.effects.iter().any(|effect| matches!(effect, Effect::AssignWorker { operation: key, backfill: Some(gang_scheduler::BackfillKind::Speculative { .. }), .. } if *key == operation)), "an eligible holder must not grant a lease");
    sim.check_invariants("backfill arrival");
    operation
}

pub(crate) fn lease(sim: &Sim, operation: OperationKey) -> Option<gang_scheduler::BackfillLease> {
    let attempts = sim.scheduler.attempts();
    attempts
        .get(attempts.active_for_operation(operation)?)?
        .backfill_lease()
}
