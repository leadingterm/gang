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

#[cfg(test)]
mod harness {
    use std::cmp::Ordering;
    use std::collections::hash_map::Entry;
    use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
    use std::num::NonZeroU32;
    use std::ops::RangeInclusive;
    use std::sync::Arc;
    use std::time::Duration;

    use gang_clock::{Tick, Timestamp};
    use gang_config::{ActionsConfig, ScalingConfig, WholeKib};
    use gang_scheduler::{
        AdmissionRequest, AttemptKey, AttemptPhase, AttemptUsage, CancelCause, Census,
        CompletionStatus, DeclineReason, Effect, Effects, ExecuteError, HeadroomEvents, KillCause,
        Learned, Now, OldestQueued, Operation, OperationKey, OperationStage, OperationUpdate,
        PriorityTier, QueueKey, RegisterError, RehomeReason, RetryCounts, Scheduler,
        SchedulerPolicy, SketchKey, Worker, WorkerCompleted, WorkerEvent, WorkerExecuted,
        WorkerFailure, WorkerFailureCode, WorkerKey, WorkerRegistration, candidate_fleets,
        cmp_reserved_cpu_fraction, compare_workers, select_worker_for_operation,
        weight_for_reservation,
    };
    use gang_spi::{
        ActionsView, ControllerDrain, LearnedHistory, ListingLimits, ObservedCapacity,
        SchedulerSnapshot,
    };
    use gang_types::{
        ActionEnvironment, ActionResources, AttemptId, BuildId, Bytes, Capability, CpuWeight,
        Digest, FleetActionPolicy, FleetCatalog, FleetName, FleetProperties, FleetSet, InstanceId,
        InstanceType, Isa, Mnemonic, NonZeroBytes, OperationName, Resources, SourceId, TargetLabel,
        WorkerId, property,
    };

    const CURRENT_VERSION: &str = "0.3.9";
    const STALE_VERSION: &str = "0.3.8";
    const INITIAL_WALL_MS: u64 = 1_700_000_000_000;

    /// Deterministic `Xoshiro256**` PRNG seeded via `SplitMix64` (zero external RNG dependencies).
    #[derive(Debug, Clone)]
    struct Rng {
        state: [u64; 4],
    }

    impl Rng {
        fn from_seed(seed: u64) -> Self {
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

        fn next_u64(&mut self) -> u64 {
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

        fn range(&mut self, upper: usize) -> usize {
            if upper <= 1 {
                return 0;
            }
            let bound = u64::try_from(upper).expect("usize fits u64");
            usize::try_from(self.next_u64() % bound).expect("remainder fits usize")
        }

        fn range_u64(&mut self, low: u64, high_inclusive: u64) -> u64 {
            if high_inclusive <= low {
                return low;
            }
            let span = high_inclusive - low + 1;
            low + (self.next_u64() % span)
        }

        fn chance(&mut self, numerator: u64, denominator: u64) -> bool {
            self.next_u64() % denominator < numerator
        }

        fn uuid_bytes(&mut self) -> [u8; 16] {
            let hi = self.next_u64().to_be_bytes();
            let lo = self.next_u64().to_be_bytes();
            let mut out = [0_u8; 16];
            out[..8].copy_from_slice(&hi);
            out[8..].copy_from_slice(&lo);
            out
        }
    }

    fn multi_fleet_catalog() -> FleetCatalog {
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

    fn sim_policy(seed: u64) -> SchedulerPolicy {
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
    struct DedupTemplate {
        action_digest: Digest,
        command_digest: String,
        platform_properties: BTreeMap<String, String>,
        target: Option<TargetLabel>,
        mnemonic: Option<Mnemonic>,
    }

    #[derive(Debug, Clone)]
    struct WorkerPreState {
        id: WorkerId,
        fleet: usize,
        available: bool,
        free: ActionResources,
        reserved_cpu: u64,
        capacity_cpu: u64,
        gate_running: u32,
        last_assigned_seq: u64,
        held_head: Option<QueueKey>,
        environment: Option<ActionEnvironment>,
    }

    #[derive(Debug, Default)]
    struct SimMetrics {
        executes: usize,
        dedups: usize,
        assigns: usize,
        accepts: usize,
        declines_disk: usize,
        declines_draining: usize,
        executed_ok: usize,
        executed_kills: usize,
        completed_ok: usize,
        completed_fail: usize,
        cancels: usize,
        worker_losses: usize,
        timer_sweeps: usize,
        cordons: usize,
        replacements: usize,
        retain_drains: usize,
        backward_wall_jumps: usize,
        capacity_refits: usize,
        pinned_admits: usize,
    }

    impl SimMetrics {
        fn accumulate(&mut self, other: &Self) {
            self.executes += other.executes;
            self.dedups += other.dedups;
            self.assigns += other.assigns;
            self.accepts += other.accepts;
            self.declines_disk += other.declines_disk;
            self.declines_draining += other.declines_draining;
            self.executed_ok += other.executed_ok;
            self.executed_kills += other.executed_kills;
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

    struct Sim {
        seed: u64,
        step: usize,
        rng: Rng,
        catalog: FleetCatalog,
        scheduler: Scheduler,
        tick_ms: u64,
        wall_ms: u64,
        effects: Effects,
        snap: SchedulerSnapshot,
        view: ActionsView,
        pre_workers: HashMap<WorkerKey, WorkerPreState>,
        expected_queued: Vec<QueueKey>,
        next_op_seq: u64,
        next_inst_seq: u64,
        admitted_ops: Vec<OperationKey>,
        admitted_set: HashSet<OperationKey>,
        op_initial_seq: HashMap<OperationKey, u64>,
        op_max_priority: HashMap<OperationKey, i32>,
        terminal_events: HashMap<OperationKey, OperationUpdate>,
        worker_lowered_mem: HashSet<WorkerKey>,
        dedup_pool: Vec<DedupTemplate>,
        instances: Vec<(usize, Arc<InstanceId>)>,
        metrics: SimMetrics,
        headroom: [HeadroomEvents; PriorityTier::DISPATCH_ORDER.len()],
        step_releases: [u64; PriorityTier::DISPATCH_ORDER.len()],
        fleet_worker_cap: usize,
        /// Observed declared `(fleet, instance type)` pairs, which must outlive their workers.
        declared_observed: BTreeSet<(usize, String)>,
        observed_rows: Vec<ObservedCapacity>,
        /// Each fleet's usable memory and whether an observation sets it, at the last check.
        fleet_memory: Vec<(u64, bool)>,
        /// Whether registrations report instance types, varied usable memory and a mix of rootfs
        /// identities, and requests pin rootfs identities.
        vary_capacity: bool,
        /// Whether the mid-soak rollout to `host:next` has begun.
        rolled_out: bool,
        liveness: Option<Liveness>,
    }

    /// A queued action that fits a worker with room, watched until it is placed: however many
    /// blocked actions are queued ahead of it, a fleet scan reaches it within `bound` scans.
    struct Liveness {
        operation: OperationKey,
        placeable_scans: usize,
        bound: usize,
    }

    impl Sim {
        fn new(seed: u64, catalog: FleetCatalog, policy: SchedulerPolicy) -> Self {
            let learned = Learned::new(&policy.actions, &policy.scaling, catalog.len())
                .expect("valid learned");
            Self::with_learned(seed, catalog, policy, learned)
        }

        fn with_learned(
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
            Self {
                seed,
                step: 0,
                rng: Rng::from_seed(seed),
                catalog,
                scheduler,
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
            }
        }

        fn now(&self) -> Now {
            Now {
                tick: Tick::from_elapsed(Duration::from_millis(self.tick_ms)),
                wall: Timestamp::from_unix_millis(self.wall_ms),
            }
        }

        fn advance_clock(&mut self, delta_ms: u64, allow_backward_wall: bool) {
            self.tick_ms = self.tick_ms.saturating_add(delta_ms);
            if allow_backward_wall && self.rng.chance(1, 14) {
                let jump_back_ms = self.rng.range_u64(1_000, 30_000);
                self.wall_ms = self.wall_ms.saturating_sub(jump_back_ms).max(60_000);
                self.metrics.backward_wall_jumps += 1;
            } else {
                self.wall_ms = self.wall_ms.saturating_add(delta_ms);
            }
        }

        fn fleet_name(&self, fleet_idx: usize) -> FleetName {
            FleetName::try_new(self.catalog.fleets()[fleet_idx].name()).expect("valid fleet name")
        }

        fn capture_pre_workers(&mut self) {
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
        fn drain_headroom_events(&mut self) -> [u64; PriorityTier::DISPATCH_ORDER.len()] {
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

        fn make_worker_reg(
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
        fn worker_rootfs(&mut self) -> ActionEnvironment {
            let identity = match (self.vary_capacity, self.rolled_out, self.rng.range(4)) {
                (true, false, 0) | (true, true, 1) => "host:old",
                (true, true, 2 | 3) => "host:next",
                _ => "host:sim",
            };
            identity.parse().expect("valid env")
        }

        /// The rootfs a request pins, if any: one in three with varied capacity, sometimes to an
        /// identity no fleet serves any more, which admission refuses.
        fn request_pin(&mut self) -> Option<&'static str> {
            if !self.vary_capacity || !self.rng.chance(1, 3) {
                return None;
            }
            Some(match (self.rolled_out, self.rng.range(4)) {
                (_, 0) => "host:old",
                (true, 1 | 2) => "host:next",
                _ => "host:sim",
            })
        }

        fn register_new_worker(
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

        fn register_worker(&mut self, reg: WorkerRegistration) -> Result<WorkerKey, RegisterError> {
            self.capture_pre_workers();
            let now = self.now();
            self.effects.clear();
            let res = self.scheduler.register(now, reg, &mut self.effects);
            self.verify_effects("register", false);
            self.check_invariants("register");
            res
        }

        fn random_priority(&mut self) -> i32 {
            match self.rng.range(6) {
                0 => -25,
                1 => 0,
                2 => 99,
                3 => 100,
                4 => 199,
                _ => 200 + i32::try_from(self.rng.range(101)).expect("fits i32"),
            }
        }

        fn next_op_name(&mut self) -> OperationName {
            let seq = self.next_op_seq;
            self.next_op_seq += 1;
            OperationName::try_new(format!("operations/s{}-op{seq}", self.seed))
                .expect("valid op name")
        }

        fn build_random_request(&mut self) -> AdmissionRequest {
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
            if let Some(pin) = self.request_pin() {
                props.insert(property::ACTION_ENVIRONMENT.to_owned(), pin.to_owned());
            }

            let target_id = self.rng.range(6);
            let target = Some(
                TargetLabel::try_new(format!("//pkg/m{target_id}:target")).expect("valid target"),
            );
            let mnemonics = ["Rustc", "CppCompile", "Link", "TestRunner"];
            let mnemonic = Some(
                Mnemonic::try_new(mnemonics[self.rng.range(mnemonics.len())])
                    .expect("valid mnemonic"),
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

        fn execute_request(&mut self, req: AdmissionRequest) -> Result<OperationKey, ExecuteError> {
            self.capture_pre_workers();
            let req_priority = req.priority;
            let req_source = req.source;
            let now = self.now();
            self.effects.clear();
            let result = self.scheduler.execute(now, req, &mut self.effects);

            if let Ok(op_key) = result {
                let is_new = self.admitted_set.insert(op_key);
                if is_new {
                    self.admitted_ops.push(op_key);
                    self.metrics.executes += 1;
                    if let Some(op) = self.scheduler.operations().get(op_key) {
                        self.op_initial_seq.insert(op_key, op.seq);
                        self.op_max_priority.insert(op_key, op.priority);
                        if op.environment.is_some() {
                            self.metrics.pinned_admits += 1;
                        }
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

        fn verify_gate_audit(&self, req_priority: i32, req_source: Option<SourceId>) {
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
        fn is_singleton_yield(&self, worker: WorkerKey, entry: QueueKey) -> bool {
            let Some(before) = self.pre_workers.get(&worker) else {
                return false;
            };
            let Some(head) = before.held_head else {
                return false;
            };
            PriorityTier::from_priority(entry.priority.0)
                < PriorityTier::from_priority(head.priority.0)
                && self.scheduler.workers().drainable_workers(before.fleet) <= 1
        }

        fn verify_operation_driven_placement(&self, op_key: OperationKey) {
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
            let expected = expected_best_worker(
                &self.pre_workers,
                op.environment.as_ref(),
                op.candidates,
                op.reservation,
                entry,
                |fleet, worker| {
                    self.scheduler
                        .queue()
                        .headrooms(fleet)
                        .find_map(|(head, held)| (held == worker).then_some(head))
                },
            );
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
            assert_eq!(
                assigned.map(|(worker, _)| worker),
                expected,
                "seed={} step={}: distributed placement for {op_key:?}",
                self.seed,
                self.step
            );
        }

        fn step_random(&mut self) {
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

        fn action_execute(&mut self) {
            let req = self.build_random_request();
            let _ = self.execute_request(req);
        }

        fn action_register_worker(&mut self) {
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

        fn action_accept_or_decline(&mut self) {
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

        fn action_executed(&mut self) {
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
            let (kill, oom_kills, side_mem, peak_mem_gib, peak_disk_gib) = match self.rng.range(12)
            {
                0 => (Some(KillCause::Oom), 1, false, 6, 2),
                1 => (Some(KillCause::MemoryPressure), 0, false, 10, 2),
                2 => (None, 0, true, 14, 2),
                3 => (Some(KillCause::Oom), 1, false, 40, 2),
                4 => (Some(KillCause::DiskPressure), 0, false, 2, 16),
                5 => (Some(KillCause::SoftDisk), 0, false, 2, 10),
                _ => (None, 0, false, 1, 1),
            };
            if kill.is_some() || oom_kills > 0 || side_mem {
                self.metrics.executed_kills += 1;
            } else {
                self.metrics.executed_ok += 1;
            }
            let usage = AttemptUsage {
                window_quantile_cpu_millicores: None,
                peak_memory: Some(Bytes::gib(peak_mem_gib)),
                peak_disk: Some(Bytes::gib(peak_disk_gib)),
                cpu_time: Some(Duration::from_millis(self.rng.range_u64(500, 4_000))),
                wall_time: Duration::from_millis(self.rng.range_u64(500, 3_000)),
                oom_kills,
            };
            let event = WorkerEvent::Executed(WorkerExecuted {
                attempt_id,
                usage,
                kill,
                side_channel_memory_failure: side_mem,
                deadline_exceeded: false,
            });
            self.deliver_worker_event(worker, event, "executed", true);
        }

        fn action_completed(&mut self) {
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

        fn action_keepalive(&mut self) {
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

        fn action_worker_lost(&mut self) {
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

        fn lose_worker(&mut self, worker: WorkerKey) {
            self.worker_lowered_mem.remove(&worker);
            self.metrics.worker_losses += 1;
            self.capture_pre_workers();
            let now = self.now();
            self.effects.clear();
            self.scheduler
                .on_worker_lost(now, worker, &mut self.effects);
            self.verify_effects("on_worker_lost", false);
            self.check_invariants("on_worker_lost");
        }

        fn action_watch_unwatch_cancel(&mut self) {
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
            let now = self.now();
            self.effects.clear();
            match self.rng.range(3) {
                0 => {
                    let _ = self.scheduler.watch(now, &name);
                }
                1 => {
                    self.scheduler.unwatch(now, key, &mut self.effects);
                }
                _ => {
                    self.metrics.cancels += 1;
                    self.scheduler.cancel(now, key, &mut self.effects);
                }
            }
            self.verify_effects("watch_unwatch_cancel", false);
            self.check_invariants("watch_unwatch_cancel");
        }

        fn cancel_operation(&mut self, operation: OperationKey) {
            self.capture_pre_workers();
            self.effects.clear();
            self.scheduler
                .cancel(self.now(), operation, &mut self.effects);
            self.verify_effects("cancel_operation", false);
            self.check_invariants("cancel_operation");
        }

        fn action_cordon_or_retain(&mut self) {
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
                        .replace_instance(now, &fleet_name, &inst, &mut self.effects)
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

        fn action_going_away(&mut self) {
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
                self.scheduler
                    .on_worker(now, worker, WorkerEvent::GoingAway, &mut self.effects);
            }
            self.verify_effects("going_away", false);
            self.check_invariants("going_away");
        }

        fn action_timer_sweep(&mut self) {
            self.metrics.timer_sweeps += 1;
            self.capture_pre_workers();
            let now = self.now();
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
        }

        fn deliver_worker_event(
            &mut self,
            worker: WorkerKey,
            event: WorkerEvent,
            context: &str,
            check_now: bool,
        ) {
            self.capture_pre_workers();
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
        fn count_placeable_scan(&mut self) {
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
        fn check_pending_cells(&mut self, context: &str) {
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

        fn check_liveness(&self, context: &str) {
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

        fn verify_effects(&mut self, context: &str, allow_pre_capacity_change: bool) {
            self.step_releases = self.drain_headroom_events();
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
                    Effect::KillWorker { .. }
                    | Effect::SetWorkerDraining { .. }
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
        fn holds(&self, fleet: usize, head: QueueKey, worker: WorkerKey) -> bool {
            self.scheduler
                .queue()
                .headrooms(fleet)
                .any(|hold| hold == (head, worker))
        }

        /// Judges each hold present before this step by its head, wherever it now pins: a hold
        /// that moved still holds, and one whose head left the queue went with it. Every other
        /// vanished hold needs a release counted under a reason other than dispatch: per tier,
        /// the step counts at least as many as holds of that tier vanished across all fleets.
        fn verify_hold_releases(&self, context: &str) {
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
        fn verify_released_heads_keep_rank(&self, context: &str) {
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
        fn verify_assign_effect(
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
            self.verify_held_assignment(
                worker,
                operation,
                op.priority,
                backfill,
                deadline,
                context,
            );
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
                !w.drain().blocks_assignment()
                    && !w.has_disk_hold()
                    && op.candidates.contains(w.fleet),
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
        fn verify_held_assignment(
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

        fn check_invariants(&mut self, context: &str) {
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
        fn check_capacity(&mut self, context: &str) {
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
                // A running pinned action is refitted to the fleets serving its rootfs when it
                // requeues; every other live action follows them at once.
                let follows = op.stage == OperationStage::Queued || op.environment.is_none();
                if let Some(profile) = self.scheduler.profile(key).filter(|_| follows) {
                    let may_hold = candidate_fleets(
                        capacity.current(),
                        profile.admitted(
                            capacity.current(),
                            op.environment.as_ref(),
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
        fn check_distinct_pins(&self, context: &str) {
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

        fn check_worker_ledgers(&mut self, context: &str) {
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

        fn check_attempt_indices(&self, context: &str) {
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

        fn check_operations_and_queue(&mut self, context: &str) {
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

        fn check_snapshot_parity(&mut self, context: &str) {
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
                    cordon.replacing,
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
        fn check_replacement_cordons(&self, context: &str) {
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

        fn check_listing_parity(&mut self, _context: &str) {
            let expected_executing = self.count_executing();
            let total_queued = self.scheduler.queue().len();

            self.scheduler.actions(
                ListingLimits {
                    running: 2,
                    queued: 3,
                },
                &mut self.view,
            );
            assert_eq!(self.view.running.len(), expected_executing.min(2));
            assert_eq!(
                self.view.running.len()
                    + usize::try_from(self.view.truncated_running).expect("fits"),
                expected_executing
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
                let seen =
                    &mut tier_seen[PriorityTier::from_priority(op.priority).dispatch_index()];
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
                self.check_full_listing(expected_executing, total_queued);
            }
        }

        fn check_full_listing(&mut self, expected_executing: usize, total_queued: usize) {
            self.scheduler.actions(
                ListingLimits {
                    running: usize::MAX,
                    queued: usize::MAX,
                },
                &mut self.view,
            );
            assert_eq!(self.view.truncated_running, 0);
            assert_eq!(self.view.truncated_queued, 0);
            assert_eq!(self.view.running.len(), expected_executing);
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

        fn count_executing(&self) -> usize {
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

        fn prepare_quiescence_workers(&mut self) -> Vec<WorkerKey> {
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

        fn run_to_quiescence(&mut self) {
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

        fn advance_to_tick(&mut self, deadline: Tick) {
            let target_ms =
                u64::try_from(deadline.saturating_duration_since(Tick::ORIGIN).as_millis())
                    .expect("fits u64");
            if target_ms > self.tick_ms {
                self.advance_clock(target_ms - self.tick_ms, false);
            }
        }

        fn assert_quiesced_and_drain_timers(&mut self) {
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
        }
    }

    fn quiesce_event_for(phase: AttemptPhase, attempt_id: AttemptId, wall_ms: u64) -> WorkerEvent {
        match phase {
            AttemptPhase::Offered => WorkerEvent::Accept { attempt_id },
            AttemptPhase::Running => WorkerEvent::Executed(WorkerExecuted {
                attempt_id,
                usage: AttemptUsage {
                    window_quantile_cpu_millicores: None,
                    peak_memory: Some(Bytes::gib(1)),
                    peak_disk: Some(Bytes::gib(1)),
                    cpu_time: Some(Duration::from_secs(1)),
                    wall_time: Duration::from_secs(1),
                    oom_kills: 0,
                },
                kill: None,
                side_channel_memory_failure: false,
                deadline_exceeded: false,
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

    fn verify_exact_qos_weight(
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

    fn expected_best_worker(
        pre: &HashMap<WorkerKey, WorkerPreState>,
        pin: Option<&ActionEnvironment>,
        candidates: FleetSet,
        reservation: ActionResources,
        entry: QueueKey,
        held: impl Fn(usize, WorkerKey) -> Option<QueueKey>,
    ) -> Option<WorkerKey> {
        for fleet in candidates {
            let mut best: Option<(WorkerKey, &WorkerPreState, bool)> = None;
            for (&key, state) in pre {
                if state.fleet != fleet
                    || !state.available
                    || pin.is_some_and(|pin| state.environment.as_ref() != Some(pin))
                {
                    continue;
                }
                let other = held(fleet, key).filter(|&head| head != entry);
                if other.is_some_and(|head| {
                    PriorityTier::from_priority(entry.priority.0)
                        <= PriorityTier::from_priority(head.priority.0)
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

    fn simple_request(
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
            platform_properties: [(property::ISA.to_owned(), "x86-64".to_owned())]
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

    #[test]
    fn whole_worker_action_survives_a_stream_of_small_actions() {
        for worker_count in [1, 2] {
            let catalog = FleetCatalog::try_new(vec![FleetProperties::new(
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
            .expect("catalog");
            let mut policy = sim_policy(91);
            policy.actions.cold_start.cpu_millicores = NonZeroU32::new(890).expect("cpu");
            policy.actions.cold_start.memory = WholeKib::from_units(10 * 1024);
            policy.actions.cold_start.disk = WholeKib::from_units(1024 * 1024);
            let mut sim = Sim::new(91, catalog, policy);
            for index in 0..worker_count {
                sim.register_new_worker(
                    0,
                    Arc::new(InstanceId::try_new(format!("i-stream-{index}")).expect("instance")),
                    false,
                    false,
                    None,
                )
                .expect("worker");
            }
            for index in 0..worker_count * 16 {
                let name = format!("operations/small-{index}");
                sim.execute_request(simple_request(
                    &name,
                    name.as_bytes(),
                    100,
                    false,
                    None,
                    None,
                ))
                .expect("small");
            }
            let attempts = sim.scheduler.attempts();
            let initial: Vec<_> = attempts
                .iter()
                .map(|(_, a)| (a.worker, a.id.clone()))
                .collect();
            let mut large = simple_request("operations/whole", b"whole", 200, false, None, None);
            large.platform_properties.insert(
                property::MEMORY_KB.to_owned(),
                (60_u64 * 1024 * 1024).to_string(),
            );
            let large = sim.execute_request(large).expect("large");
            // Complete all initial attempts in discrete event order; a fresh small action arrives
            // after every release. At least one worker must drain instead of accepting backfill.
            for (index, (worker, attempt_id)) in initial.into_iter().enumerate() {
                sim.advance_clock(1, false);
                sim.deliver_worker_event(
                    worker,
                    WorkerEvent::Executed(WorkerExecuted {
                        attempt_id,
                        usage: AttemptUsage::default(),
                        kill: None,
                        side_channel_memory_failure: false,
                        deadline_exceeded: false,
                    }),
                    "small finished",
                    true,
                );
                let name = format!("operations/stream-{index}");
                sim.execute_request(simple_request(
                    &name,
                    name.as_bytes(),
                    100,
                    false,
                    None,
                    None,
                ))
                .expect("stream");
            }
            assert_eq!(
                sim.scheduler.operations().get(large).expect("large").stage,
                OperationStage::Running,
                "large action starved under continuous 890 mCPU arrivals"
            );
            let attempt = sim
                .scheduler
                .attempts()
                .active_for_operation(large)
                .expect("large attempt");
            assert_eq!(
                sim.scheduler
                    .attempts()
                    .get(attempt)
                    .expect("attempt")
                    .reservation
                    .cpu_millicores,
                15_000
            );
            sim.run_to_quiescence();
        }
    }

    fn headroom_request(name: &str, priority: i32, memory_gib: u64) -> AdmissionRequest {
        let mut req = simple_request(name, name.as_bytes(), priority, false, None, None);
        req.platform_properties.insert(
            property::MEMORY_KB.to_owned(),
            (memory_gib * 1024 * 1024).to_string(),
        );
        req
    }

    fn headroom_catalog() -> FleetCatalog {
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

    fn headroom_policy(seed: u64) -> SchedulerPolicy {
        let mut policy = sim_policy(seed);
        policy.worker_timeout = Duration::from_mins(5);
        policy.attempt_budget = Duration::from_mins(5);
        policy.dispatch_ack_timeout = Duration::from_mins(5);
        policy.client_action_timeout = Duration::from_mins(5);
        policy
    }

    fn occupied_headroom_fleet() -> (Sim, Vec<(WorkerKey, AttemptId)>) {
        let mut sim = Sim::new(92, headroom_catalog(), headroom_policy(92));
        let blockers = occupy_headroom_workers(&mut sim, "i-aged", 3);
        (sim, blockers)
    }

    /// Registers `count` workers and runs a 32 GiB Background blocker on each.
    fn occupy_headroom_workers(
        sim: &mut Sim,
        instance_prefix: &str,
        count: usize,
    ) -> Vec<(WorkerKey, AttemptId)> {
        for index in 0..count {
            sim.register_new_worker(
                0,
                Arc::new(
                    InstanceId::try_new(format!("{instance_prefix}-{index}")).expect("instance"),
                ),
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

    /// Four workers full of fillers, two blocked tiers and a watched action last in the second,
    /// with the fillers of the workers that hold nothing in the order they are to be released.
    fn two_blocked_tiers(
        limit: usize,
        watched_gib: u64,
    ) -> (Sim, OperationKey, Vec<(WorkerKey, AttemptId)>) {
        let mut policy = sim_policy(93);
        policy.worker_timeout = Duration::from_mins(30);
        policy.attempt_budget = Duration::from_mins(30);
        policy.dispatch_ack_timeout = Duration::from_mins(30);
        policy.client_action_timeout = Duration::from_mins(30);
        policy.dispatch_scan_limit = limit;
        let mut sim = Sim::new(93, headroom_catalog(), policy);
        for index in 0..4 {
            sim.register_new_worker(
                0,
                Arc::new(InstanceId::try_new(format!("i-worker-{index}")).expect("instance")),
                false,
                false,
                None,
            )
            .expect("worker");
        }
        // Seven fillers of 2 CPUs and 8 GiB fill each 15-CPU, 60 GiB worker to within 1 CPU and
        // 4 GiB. The blocked actions need 55 GiB, which fits only when seven fillers of a worker
        // are gone, and the watched one 12 GiB, which fits after the first.
        let fillers: Vec<_> = (0..28)
            .map(|index| {
                let name = format!("operations/filler-{index}");
                let key = sim
                    .execute_request(headroom_request(&name, 10, 8))
                    .expect("filler");
                running_attempt(&sim, key)
            })
            .collect();
        let gate = limit + 2;
        let interactive = 2 * limit + 5;
        for (tier, priority, count) in [("gate", 200, gate), ("interactive", 100, interactive)] {
            for index in 0..count {
                sim.execute_request(headroom_request(
                    &format!("operations/{tier}-{index}"),
                    priority,
                    55,
                ))
                .expect("blocked");
            }
        }
        let watched = sim
            .execute_request(headroom_request("operations/watched", 100, watched_gib))
            .expect("watched");
        // Each tier holds a worker, as the EASY rule intends, so capacity the watched action can
        // use appears only on the other two.
        let held: HashSet<WorkerKey> = sim
            .scheduler
            .queue()
            .headrooms(0)
            .map(|(_, worker)| worker)
            .collect();
        assert!(!held.is_empty(), "a blocked head holds a worker");
        let mut open: Vec<Vec<(WorkerKey, AttemptId)>> = Vec::new();
        for filler in fillers
            .into_iter()
            .filter(|(worker, _)| !held.contains(worker))
        {
            match open.iter_mut().find(|group| group[0].0 == filler.0) {
                Some(group) => group.push(filler),
                None => open.push(vec![filler]),
            }
        }
        // Release round-robin over the open workers, so no worker frees enough for the blocked
        // actions before the watched one has had every chance.
        let releases: Vec<_> = (0..7)
            .flat_map(|round| {
                open.iter()
                    .filter_map(move |group| group.get(round))
                    .cloned()
            })
            .collect();
        (sim, watched, releases)
    }

    /// A fleet scan inspects at most `dispatch_scan_limit` blocked entries per segment, so an
    /// action that fits a worker with room is reached within `2 * ceil(N / L)` scans, where `N`
    /// counts every entry queued with it, ahead or behind, and the arrivals that join the queue
    /// before the cursor wraps: the cursor may have just passed it. The invariant is checked
    /// after every step: scans keep coming after the bound, so a scan that never reaches the
    /// action fails there, not only in the final assertion.
    ///
    /// Two tiers are blocked: `L + 2` Gate and `2L + 5` Interactive actions, with the watched
    /// action last in Interactive. `churn` adds a stream of more urgent arrivals and scans that
    /// follow a directly placed action, each of which restarts the tier rotation.
    fn assert_placeable_work_is_reached_behind_two_blocked_tiers(churn: bool, watched_gib: u64) {
        let limit = 4;
        let (mut sim, watched, releases) = two_blocked_tiers(limit, watched_gib);
        let (gate, interactive) = (limit + 2, 2 * limit + 5);
        let arrivals = if churn { releases.len() } else { 0 };
        let bound = 2 * (gate + interactive + 1 + arrivals).div_ceil(limit);
        sim.liveness = Some(Liveness {
            operation: watched,
            placeable_scans: 0,
            bound,
        });
        let is_running = |sim: &Sim| {
            sim.scheduler
                .operations()
                .get(watched)
                .is_some_and(|op| op.stage == OperationStage::Running)
        };

        for (index, (worker, attempt_id)) in releases.into_iter().enumerate() {
            if is_running(&sim) {
                break;
            }
            release_compute(&mut sim, worker, attempt_id);
            if churn {
                // More urgent work arrives ahead of everything the cursor has inspected.
                sim.execute_request(headroom_request(
                    &format!("operations/urgent-{index}"),
                    150,
                    55,
                ))
                .expect("urgent");
            }
        }
        // Scans that follow a placed action restart the rotation, and they keep coming.
        for index in 0..(3 * bound).saturating_mul(usize::from(churn)) {
            if is_running(&sim) {
                break;
            }
            let tiny = sim
                .execute_request(headroom_request(&format!("operations/tiny-{index}"), 10, 1))
                .expect("tiny");
            let (worker, attempt_id) = running_attempt(&sim, tiny);
            release_compute(&mut sim, worker, attempt_id);
        }

        assert!(
            is_running(&sim),
            "a fitting action behind {} blocked ones was never placed",
            gate + interactive
        );
    }

    #[test]
    fn placeable_work_behind_two_blocked_tiers_is_placed_in_bounded_scans() {
        assert_placeable_work_is_reached_behind_two_blocked_tiers(false, 12);
    }

    #[test]
    fn placeable_work_is_placed_in_bounded_scans_when_every_scan_restarts_the_rotation() {
        assert_placeable_work_is_reached_behind_two_blocked_tiers(true, 12);
    }

    /// The watched action fits only after four releases on a worker, by which time the cursor
    /// has been through the whole queue and wrapped, so only a cleared cursor reaches it again.
    #[test]
    fn placeable_work_the_cursor_already_passed_is_reached_again_after_the_wrap() {
        assert_placeable_work_is_reached_behind_two_blocked_tiers(false, 32);
    }

    #[test]
    fn aged_interactive_head_drains_while_a_gate_waits_and_other_workers_backfill() {
        let (mut sim, blockers) = occupied_headroom_fleet();
        let gate = sim
            .execute_request(headroom_request("operations/gate", 200, 60))
            .expect("gate");
        let interactive = sim
            .execute_request(headroom_request("operations/large", 100, 60))
            .expect("large");
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(gate)
                .is_none()
        );
        let (head, gate_worker) = sim.scheduler.queue().headroom(0).expect("eager gate hold");
        assert_eq!(head.key, gate);
        assert_eq!(sim.scheduler.queue().headrooms(0).count(), 1);
        sim.advance_clock(30_000, false);
        assert_eq!(sim.scheduler.next_deadline(), Some(sim.now().tick));
        sim.action_timer_sweep();
        let worker = sim
            .scheduler
            .queue()
            .headrooms(0)
            .find_map(|(head, worker)| (head.key == interactive).then_some(worker))
            .expect("interactive ages while gate still holds a worker");
        assert_ne!(worker, gate_worker);
        let small = sim
            .execute_request(headroom_request("operations/refill", 199, 4))
            .expect("refill");
        let attempts = sim.scheduler.attempts();
        let refill = attempts
            .get(attempts.active_for_operation(small).expect("refill runs"))
            .expect("refill ledger");
        assert_ne!(refill.worker, gate_worker);
        assert_ne!(refill.worker, worker);

        let (_, attempt_id) = blockers
            .into_iter()
            .find(|(key, _)| *key == worker)
            .expect("blocker");
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id,
                usage: AttemptUsage::default(),
                kill: None,
                side_channel_memory_failure: false,
                deadline_exceeded: false,
            }),
            "interactive worker released",
            true,
        );
        // With two hold slots, Gate and Interactive have one each: the Interactive hold is within
        // its share, so the waiting Gate head cannot preempt it.
        assert_eq!(
            running_attempt(&sim, interactive).0,
            worker,
            "the Interactive head takes the worker its hold drained"
        );
        assert_eq!(
            sim.scheduler.operations().get(gate).expect("gate").stage,
            OperationStage::Queued
        );
        assert_eq!(
            sim.scheduler
                .queue()
                .headrooms(0)
                .find_map(|(head, pinned)| (head.key == gate).then_some(pinned)),
            Some(gate_worker),
            "the Gate head keeps draining its own worker"
        );
        let events = sim.headroom[PriorityTier::Interactive.dispatch_index()];
        assert_eq!((events.displaced, events.repinned), (0, 0));
        sim.run_to_quiescence();
    }

    #[test]
    fn long_running_backfill_cannot_reset_the_gate_workers_drain() {
        let (mut sim, blockers) = occupied_headroom_fleet();
        let gate = sim
            .execute_request(headroom_request("operations/gate", 200, 60))
            .expect("gate");
        let (_, gate_worker) = sim.scheduler.queue().headroom(0).expect("eager gate hold");
        for index in 0..2 {
            sim.execute_request(headroom_request(
                &format!("operations/fill-{index}"),
                100,
                20,
            ))
            .expect("fill unheld worker");
        }
        sim.advance_clock(120_000, false);
        sim.action_timer_sweep();
        assert_eq!(
            sim.scheduler.queue().headroom(0).map(|(_, worker)| worker),
            Some(gate_worker),
            "gate retains its worker beyond the aged hold interval"
        );
        let after_expiry = sim
            .execute_request(headroom_request("operations/after-expiry", 100, 25))
            .expect("after expiry");
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(after_expiry)
                .is_none()
        );
        let (_, attempt_id) = blockers
            .into_iter()
            .find(|(worker, _)| *worker == gate_worker)
            .expect("gate blocker");
        sim.advance_clock(1_000, false);
        sim.deliver_worker_event(
            gate_worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id,
                usage: AttemptUsage::default(),
                kill: None,
                side_channel_memory_failure: false,
                deadline_exceeded: false,
            }),
            "last gate blocker released at 121s",
            true,
        );
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(gate)
                .is_some(),
            "the gate must start in the same dispatch pass that frees its worker"
        );
        sim.run_to_quiescence();
    }

    #[test]
    fn aged_hold_stays_pinned_through_long_drain() {
        let (mut sim, blockers) = occupied_headroom_fleet();
        let gate = sim
            .execute_request(headroom_request("operations/gate", 200, 60))
            .expect("gate");
        let mut small_blockers = Vec::new();
        for index in 0..2 {
            let refill = sim
                .execute_request(headroom_request(
                    &format!("operations/small-{index}"),
                    10,
                    8,
                ))
                .expect("backfill");
            small_blockers.push(running_attempt(&sim, refill));
        }
        let interactive = sim
            .execute_request(headroom_request("operations/aged", 100, 60))
            .expect("aged");
        sim.advance_clock(30_000, false);
        sim.action_timer_sweep();
        let pinned = |sim: &Sim| {
            sim.scheduler
                .queue()
                .headrooms(0)
                .find_map(|(head, worker)| (head.key == interactive).then_some(worker))
        };
        let held = pinned(&sim).expect("aged hold");
        let (_, short) = small_blockers
            .into_iter()
            .find(|(worker, _)| *worker == held)
            .expect("part of drain");
        let (_, long) = blockers
            .into_iter()
            .find(|(worker, _)| *worker == held)
            .expect("last blocker");

        sim.advance_clock(110_000, false);
        release_compute(&mut sim, held, short);
        sim.advance_clock(10_000, false);
        sim.action_timer_sweep();
        assert_eq!(pinned(&sim), Some(held));

        sim.advance_clock(110_000, false);
        sim.action_timer_sweep();
        assert_eq!(pinned(&sim), Some(held));
        let ages: Vec<_> = sim
            .scheduler
            .queue()
            .headroom_ages(0, PriorityTier::Interactive, sim.now().tick)
            .collect();
        assert_eq!(
            ages,
            [Duration::from_secs(230)],
            "the pinned hold retains its original age through partial drain"
        );
        let refill = sim
            .execute_request(headroom_request("operations/new-refill", 199, 16))
            .expect("refill");
        assert_ne!(
            running_attempt(&sim, refill).0,
            held,
            "a long drain did not allow refill"
        );
        sim.advance_clock(1_000, false);
        release_compute(&mut sim, held, long);
        // With two hold slots, Gate and Interactive have one each: the aged Interactive hold is
        // within its share, so the waiting Gate head cannot preempt it.
        assert_eq!(
            running_attempt(&sim, interactive).0,
            held,
            "at 261 s the drained worker goes to the aged Interactive hold's head"
        );
        assert_eq!(
            sim.scheduler.operations().get(gate).expect("gate").stage,
            OperationStage::Queued
        );
        sim.run_to_quiescence();
    }

    fn running_attempt(sim: &Sim, operation: OperationKey) -> (WorkerKey, AttemptId) {
        let attempts = sim.scheduler.attempts();
        let attempt = attempts
            .get(attempts.active_for_operation(operation).expect("running"))
            .expect("attempt");
        (attempt.worker, attempt.id.clone())
    }

    fn release_compute(sim: &mut Sim, worker: WorkerKey, attempt_id: AttemptId) {
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id,
                usage: AttemptUsage::default(),
                kill: None,
                side_channel_memory_failure: false,
                deadline_exceeded: false,
            }),
            "headroom drain progress",
            true,
        );
    }

    /// Minutes until each worker's last filler finishes. Placement ranking prefers worker 0,
    /// which drains last; workers 7, 3 and 9 drain first.
    const DRAIN_MINUTES: [u64; 13] = [22, 14, 19, 9, 16, 12, 20, 7, 17, 11, 21, 15, 18];
    const DRAIN_FILLERS: u64 = 5;
    const DRAIN_FILLER_CORES: u64 = 3;
    const DRAIN_BACKLOG: usize = 300;
    const SHORT_BACKLOG_MS: u64 = 120_000;
    const LONG_BACKLOG_MS: u64 = 1_800_000;
    const HEAD_MILLICORES: u64 = 13_984;

    const DRAIN_SEED: u64 = 97;
    const MIXED_HEADS: usize = 3;
    const SHARDS: usize = 24;
    const SHARD_MS: u64 = 600_000;
    const MIXED_ROUNDS: usize = 40;
    const COMPILES_PER_TEST: usize = 6;
    const COMPILE_MS: u64 = 60_000;
    const LINK_MS: u64 = 120_000;
    /// Completions in the mixed scenario land up to 20% early or late.
    const MIXED_JITTER_PERMILLE: u64 = 200;
    const TEST_MS: u64 = 300_000;

    /// The learned runtimes of the mixed scenario's Interactive compiles, links and tests.
    fn interactive_history() -> [(String, &'static str, u64); 3] {
        [
            ("//mixed:compile".to_owned(), "Compile", COMPILE_MS),
            ("//mixed:link".to_owned(), "Link", LINK_MS),
            ("//mixed:test".to_owned(), "Test", TEST_MS),
        ]
    }

    /// Every filler's learned runtime.
    fn filler_history() -> Vec<(String, &'static str, u64)> {
        let mut history = Vec::new();
        for worker in 0..DRAIN_MINUTES.len() {
            for slot in 1..=DRAIN_FILLERS {
                history.push((filler_target(worker, slot), "Fill", filler_ms(worker, slot)));
            }
        }
        history
    }

    /// Filler `slot` (1-based) on `worker` ends at that share of the worker's drain time.
    fn filler_ms(worker: usize, slot: u64) -> u64 {
        DRAIN_MINUTES[worker] * 60_000 * slot / DRAIN_FILLERS
    }

    fn filler_target(worker: usize, slot: u64) -> String {
        format!("//drain:fill-{worker}-{slot}")
    }

    /// Workers in the order their fillers drain.
    fn drain_order() -> Vec<usize> {
        let mut order: Vec<usize> = (0..DRAIN_MINUTES.len()).collect();
        order.sort_by_key(|&worker| DRAIN_MINUTES[worker]);
        order
    }

    /// Millicore-ms that `worker`'s fillers free before it drains, which no refill may use while
    /// a hold pins it from the start.
    fn released_before_drain(worker: usize) -> u128 {
        let drain_ms = filler_ms(worker, DRAIN_FILLERS);
        (1..DRAIN_FILLERS)
            .map(|slot| {
                let unused_ms = drain_ms - filler_ms(worker, slot);
                u128::from(DRAIN_FILLER_CORES * 1_000 * unused_ms)
            })
            .sum()
    }

    /// Whether `op` could start draining `worker` for a hold: the worker accepts assignments,
    /// a single-use one has not started its action, it has no disk hold, it serves `op`'s fleet
    /// and rootfs pin, and empty it fits `op`.
    fn drainable(worker: &Worker, op: &Operation) -> bool {
        let capacity = worker.ledger.capacity();
        !worker.drain().blocks_assignment()
            && (!worker.is_single_use()
                || (!worker.is_single_use_exhausted() && worker.inflight_attempts == 0))
            && !worker.has_disk_hold()
            && op.candidates.contains(worker.fleet)
            && op
                .environment
                .as_ref()
                .is_none_or(|pin| worker.environment() == Some(pin))
            && op.reservation.cpu_millicores <= capacity.cpu_millicores
            && op.reservation.memory <= capacity.memory
            && op.reservation.disk <= capacity.disk
    }

    /// Whether `op` could be placed on `worker` now, holds aside: the worker accepts work, serves
    /// `op`'s fleet and rootfs pin, has a free slot and no disk hold, and its free capacity fits
    /// `op`.
    fn fits_now(worker: &Worker, op: &Operation) -> bool {
        let free = worker.ledger.free();
        worker.is_available_for_dispatch()
            && op.candidates.contains(worker.fleet)
            && op
                .environment
                .as_ref()
                .is_none_or(|pin| worker.environment() == Some(pin))
            && op.reservation.cpu_millicores <= free.cpu_millicores
            && op.reservation.memory <= free.memory
            && op.reservation.disk <= free.disk
    }

    fn origin_ms(tick: Tick) -> u64 {
        u64::try_from(tick.saturating_duration_since(Tick::ORIGIN).as_millis()).expect("fits u64")
    }

    fn drain_request(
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

    struct Finish {
        at_ms: u64,
        worker: WorkerKey,
        attempt_id: AttemptId,
        operation: OperationKey,
    }

    /// 15-core workers whose attempts are acknowledged in the step that dispatches them and
    /// complete at a chosen runtime, with the free CPU each leaves idle while other work waits.
    struct DrainFleet {
        sim: Sim,
        workers: Vec<WorkerKey>,
        heads: Vec<OperationKey>,
        /// Worker and time each operation was first dispatched to.
        starts: HashMap<OperationKey, (WorkerKey, u64)>,
        /// The tier and time of every first dispatch, in order.
        dispatches: Vec<(PriorityTier, u64)>,
        /// When each operation was submitted.
        submitted: HashMap<OperationKey, u64>,
        /// Completions land up to this many permille early or late, drawn from `jitter`.
        jitter_permille: u64,
        /// The fleet's own stream for completion jitter, seeded like the simulation but apart
        /// from it, so draws the scheduler or harness make never shift a seed's completions.
        jitter: Rng,
        /// The 8-core Interactive tests of the mixed scenario, in submission order.
        tests: Vec<OperationKey>,
        /// Every Interactive compile, link and test, with the cores it reserves.
        interactive: Vec<(OperationKey, u64)>,
        /// When each operation's attempt completed.
        ended: HashMap<OperationKey, u64>,
        runtimes: HashMap<OperationKey, u64>,
        finishes: Vec<Finish>,
        /// Free millicore-ms per worker while one of `heads` pins it and other work waits.
        held_idle: Vec<u128>,
        /// Free millicore-ms on workers neither pinned for nor running one of `heads`, while
        /// other work waits.
        other_idle: u128,
        /// Free millicore-ms on every worker while anything is queued.
        fleet_idle: u128,
        started_ms: u64,
    }

    impl DrainFleet {
        /// An empty fleet that learned each `(target, mnemonic, runtime_ms)` from enough
        /// identical samples to grant speculation.
        fn with_history(history: &[(String, &str, u64)]) -> Self {
            Self::seeded(DRAIN_SEED, history)
        }

        /// [`Self::with_history`] drawing from the RNG seeded with `seed`.
        fn seeded(seed: u64, history: &[(String, &str, u64)]) -> Self {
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
        fn saturated(heads: usize, backlog_ms: u64) -> Self {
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
        fn mixed(seed: u64) -> Self {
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
        fn submit_interactive_rounds(&mut self) {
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
        fn completed_core_s(&self, operations: &[(OperationKey, u64)], until_ms: u64) -> u64 {
            operations
                .iter()
                .filter(|(operation, _)| {
                    self.ended.get(operation).is_some_and(|&at| at <= until_ms)
                })
                .map(|(operation, cores)| cores * self.runtimes[operation] / 1_000)
                .sum()
        }

        /// How many Interactive and how many Gate actions were first dispatched in `window_ms`.
        fn dispatches_between(&self, window_ms: std::ops::RangeInclusive<u64>) -> (u64, u64) {
            let count = |tier| {
                self.dispatches
                    .iter()
                    .filter(|&&(dispatched, at)| dispatched == tier && window_ms.contains(&at))
                    .count() as u64
            };
            (count(PriorityTier::Interactive), count(PriorityTier::Gate))
        }

        /// Milliseconds each of `operations` waited between submission and first dispatch.
        fn waits_ms(&self, operations: &[OperationKey]) -> Vec<u64> {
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
        fn shards() -> Self {
            Self::shard_cohort(false)
        }

        /// [`Self::shards`], with the Interactive rounds of the mixed scenario queued behind the
        /// Gate backlog when `interactive`.
        fn shard_cohort(interactive: bool) -> Self {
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
        fn fill_workers(&mut self) {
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

        fn add_worker(&mut self) -> WorkerKey {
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
        fn submit_head(&mut self, name: &str) -> OperationKey {
            self.submit_head_with(name, 200, (property::CPU_MILLICORES, HEAD_MILLICORES))
        }

        /// Queues a head of `priority` and CPU reservation `cpu` that runs half an hour.
        fn submit_head_with(
            &mut self,
            name: &str,
            priority: i32,
            cpu: (&str, u64),
        ) -> OperationKey {
            let request = drain_request(name, "//drain:head", "Head", priority, cpu);
            self.submit_head_request(request, LONG_BACKLOG_MS)
        }

        /// Queues `request` as a tracked head that runs `runtime_ms` once started.
        fn submit_head_request(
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

        fn submit(&mut self, request: AdmissionRequest, runtime_ms: u64) -> OperationKey {
            let operation = self.sim.execute_request(request).expect("admitted");
            self.submitted.entry(operation).or_insert(self.sim.tick_ms);
            self.runtimes.insert(operation, runtime_ms);
            self.accept_assignments();
            operation
        }

        /// Acknowledges every assignment of the last step and schedules its completion.
        fn accept_assignments(&mut self) {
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
        fn run_until(&mut self, until_ms: u64) {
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
                    kill: None,
                    side_channel_memory_failure: false,
                    deadline_exceeded: false,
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
        fn integrate_idle(&mut self, to_ms: u64) {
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

        fn pins_for_head(&self, worker: WorkerKey) -> bool {
            self.sim
                .scheduler
                .queue()
                .headrooms(0)
                .any(|(head, pinned)| pinned == worker && self.heads.contains(&head.key))
        }

        fn runs_head(&self, worker: WorkerKey) -> bool {
            let attempts = self.sim.scheduler.attempts();
            self.heads.iter().any(|&head| {
                attempts
                    .active_for_operation(head)
                    .and_then(|attempt| attempts.get(attempt))
                    .is_some_and(|attempt| attempt.worker == worker)
            })
        }

        fn backlog_waits(&self) -> bool {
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

        fn pinned(&self, head: OperationKey) -> Option<WorkerKey> {
            self.sim
                .scheduler
                .queue()
                .headrooms(0)
                .find_map(|(holder, worker)| (holder.key == head).then_some(worker))
        }

        /// The worker `head` started on and when.
        fn head_start(&self, head: OperationKey) -> Option<(WorkerKey, u64)> {
            self.starts.get(&head).copied()
        }
    }

    /// `gang#97`: a 13,984m head on 13 saturated 15-core workers pins the worker whose learned
    /// attempts drain first, starts when that worker drains, and idles capacity only there.
    #[test]
    fn whole_worker_head_pins_the_earliest_projected_drain() {
        let mut fleet = DrainFleet::saturated(1, SHORT_BACKLOG_MS);
        let head = fleet.heads[0];
        let earliest = drain_order()[0];
        let registry = fleet.sim.scheduler.workers();
        let placement_first = fleet
            .workers
            .iter()
            .copied()
            .min_by(|&left, &right| {
                compare_workers(
                    registry.get(left).expect("worker"),
                    registry.get(right).expect("worker"),
                )
            })
            .expect("workers");
        assert_ne!(
            placement_first, fleet.workers[earliest],
            "the scenario must separate placement rank from the earliest drain"
        );
        assert_eq!(
            fleet.pinned(head),
            Some(fleet.workers[earliest]),
            "the hold must pin worker {earliest}, the earliest projected fit"
        );

        let projected_ms = fleet.started_ms + filler_ms(earliest, DRAIN_FILLERS);
        fleet.run_until(projected_ms);
        // Zero tolerance: the harness acknowledges each assignment in its dispatch step and
        // completes it at exactly its learned runtime, which are the projection's inputs.
        assert_eq!(
            fleet.head_start(head),
            Some((fleet.workers[earliest], projected_ms)),
            "the head starts when its pinned worker drains"
        );
        assert!(fleet.backlog_waits());
        assert_eq!(
            fleet.other_idle, 0,
            "the backlog refills every slot freed off the pinned worker"
        );
        // Without a hold the backlog refills each freed filler slot at once, so the hold idles at
        // most those slots until the drain: less than one worker for the drain interval.
        let lost = fleet.held_idle[earliest];
        let released = released_before_drain(earliest);
        assert!(
            lost <= released,
            "lost {lost} millicore-ms exceeds the {released} the pinned worker released"
        );
        fleet.sim.run_to_quiescence();
    }

    /// `gang#97` with several same-tier whole-worker heads: each holds its own worker, so the k-th
    /// head starts at the k-th earliest drain instead of queueing behind earlier heads' drains,
    /// and each hold idles only what its own worker frees before draining.
    #[test]
    fn same_tier_heads_each_drain_their_own_worker() {
        let order = drain_order();
        for heads in [2, 3] {
            let mut fleet = DrainFleet::saturated(heads, LONG_BACKLOG_MS);
            let last_ms = fleet.started_ms + filler_ms(order[heads - 1], DRAIN_FILLERS);
            fleet.run_until(last_ms);
            for (rank, &head) in fleet.heads.iter().enumerate() {
                let worker = order[rank];
                let drain_ms = fleet.started_ms + filler_ms(worker, DRAIN_FILLERS);
                assert_eq!(
                    fleet.head_start(head),
                    Some((fleet.workers[worker], drain_ms)),
                    "head {rank} of {heads} starts when worker {worker} drains"
                );
                let lost = fleet.held_idle[worker];
                let released = released_before_drain(worker);
                assert!(
                    lost <= released,
                    "head {rank} of {heads}: lost {lost} millicore-ms exceeds the {released} worker {worker} released"
                );
            }
            assert!(fleet.backlog_waits());
            assert_eq!(fleet.other_idle, 0, "{heads} heads idled unpinned workers");
        }
    }

    /// Seeds of the jittered mixed scenario, each drawing its own completion times.
    const MIXED_SEEDS: RangeInclusive<u64> = 1..=10;
    /// Summed over `MIXED_SEEDS`, with at most one hold per priority tier (the rule this change
    /// replaced, measured at 8b73c74 with the same jitter streams; the knob that selected it no
    /// longer exists): fleet idle CPU in core-seconds, the start in seconds of the Gate head of
    /// each queue rank, and the mean wait in seconds of the 8-core Interactive tests.
    const ONE_HOLD_PER_TIER_IDLE_CORE_S: u128 = 730_194;
    const ONE_HOLD_PER_TIER_STARTS_S: [u64; MIXED_HEADS] = [4_294, 5_990, 7_523];
    const ONE_HOLD_PER_TIER_TEST_WAIT_S: u64 = 12_150;

    /// Mixed sizes on 13 saturated 15-core workers: three 13,984m Gate heads, then rounds of six
    /// 1-core compiles, one 4-core link and one 8-core Interactive test, every completion up to
    /// 20% early or late. Every aged head may hold, up to the fleet hold limit; against one hold
    /// per tier that costs at most 5% more idle CPU and Interactive test wait, and starts no Gate
    /// head later. Compared over seeds: under jitter a pin ranked by projection can drain after a
    /// worker an unheld head would have found later, so a single seed may start one head later.
    /// On every seed the Gate heads start in queue order: capacity that frees on a younger head's
    /// worker goes to the oldest head waiting.
    #[test]
    fn mixed_sizes_cost_little_idle_and_no_head_delay() {
        let mut idle_core_s = 0_u128;
        let mut starts_s = [0_u64; MIXED_HEADS];
        let mut test_wait_s = 0_u64;
        for seed in MIXED_SEEDS {
            let mut fleet = DrainFleet::mixed(seed);
            fleet.run_until(fleet.started_ms + 3 * 3_600_000);
            assert!(
                fleet.sim.scheduler.queue().is_empty(),
                "seed {seed}: all work started"
            );
            idle_core_s += fleet.fleet_idle / 1_000_000;
            let seed_starts_s: Vec<u64> = fleet
                .heads
                .iter()
                .map(|&head| {
                    let (_, dispatched_ms) = fleet.head_start(head).expect("head started");
                    (dispatched_ms - fleet.started_ms) / 1_000
                })
                .collect();
            assert!(
                seed_starts_s.is_sorted(),
                "seed {seed}: Gate heads started out of queue order at {seed_starts_s:?} s"
            );
            for (sum, started_s) in starts_s.iter_mut().zip(seed_starts_s) {
                *sum += started_s;
            }
            let waits = fleet.waits_ms(&fleet.tests);
            let count = u64::try_from(waits.len()).expect("fits u64");
            test_wait_s += waits.iter().sum::<u64>() / count / 1_000;
        }
        assert!(
            idle_core_s * 100 <= ONE_HOLD_PER_TIER_IDLE_CORE_S * 105,
            "idle {idle_core_s} core-s exceeds one hold per tier's {ONE_HOLD_PER_TIER_IDLE_CORE_S} by over 5%"
        );
        assert!(
            u128::from(test_wait_s) * 100 <= u128::from(ONE_HOLD_PER_TIER_TEST_WAIT_S) * 105,
            "Interactive test wait {test_wait_s} s exceeds one hold per tier's {ONE_HOLD_PER_TIER_TEST_WAIT_S} s by over 5%"
        );
        for (rank, (started_s, baseline_s)) in starts_s
            .into_iter()
            .zip(ONE_HOLD_PER_TIER_STARTS_S)
            .enumerate()
        {
            assert!(
                started_s <= baseline_s,
                "Gate head {rank} started at {started_s} s summed over seeds, after {baseline_s} s with one hold per tier"
            );
        }
    }

    /// Interactive core-seconds the shard cohort scenario completes by the end of the first wave
    /// (1,260 s) and of the second (1,860 s) with at most one hold per priority tier, the rule this
    /// change replaced (measured at 8b73c74; the knob that selected it no longer exists).
    const ONE_HOLD_PER_TIER_COHORT_INTERACTIVE_CORE_S: [u64; 2] = [15_360, 43_200];

    /// The Gate shard cohort with the mixed scenario's Interactive rounds queued behind it. Hold
    /// slots follow the tier dispatch weights, so Gate keeps 9 of the 12 and Interactive 3 while
    /// both have aged blocked heads, and Gate preempts no Interactive hold within that share.
    /// Interactive keeps a measured floor of its throughput under one hold per tier through each
    /// wave and finishes all of its work by 3,600 s, as it does under one hold per tier, and the
    /// shards still start within two waves (the last at 1,800 s; 1,740 s without Interactive).
    #[test]
    fn a_gate_cohort_leaves_interactive_a_floor() {
        let mut fleet = DrainFleet::shard_cohort(true);
        let holds = fleet.workers.len() - 1;
        let order = drain_order();
        let first_wave_ms = filler_ms(order[holds - 1], DRAIN_FILLERS);
        let wave_ends = [first_wave_ms, first_wave_ms + SHARD_MS];
        let all_done_end = fleet.started_ms + 3_600_000;
        fleet.run_until(all_done_end);
        let interactive = fleet.interactive.clone();
        // The policy is weighted fair share in dispatches: while both tiers are backlogged,
        // Interactive is dispatched at least `w_I / (w_G + w_I)` of the time, less at most one
        // weight round of discretisation (the `w_I` dispatches a round gives it). Core-seconds
        // depend on the action sizes and are only reported.
        let (weight_gate, weight_interactive) = (
            u64::from(PriorityTier::Gate.dispatch_weight()),
            u64::from(PriorityTier::Interactive.dispatch_weight()),
        );
        for (wave_ms, baseline) in wave_ends
            .into_iter()
            .zip(ONE_HOLD_PER_TIER_COHORT_INTERACTIVE_CORE_S)
        {
            let until_ms = fleet.started_ms + wave_ms;
            let (interactive_dispatches, gate_dispatches) =
                fleet.dispatches_between(fleet.started_ms..=until_ms);
            let completed = fleet.completed_core_s(&interactive, until_ms);
            eprintln!(
                "Interactive by {} s: {interactive_dispatches} of {} dispatches, {completed} \
                 core-s of one hold per tier's {baseline}",
                wave_ms / 1_000,
                interactive_dispatches + gate_dispatches
            );
            let backlogged = interactive.iter().any(|(operation, _)| {
                fleet
                    .starts
                    .get(operation)
                    .is_none_or(|&(_, started_ms)| started_ms > until_ms)
            });
            assert!(
                !backlogged
                    || (interactive_dispatches + weight_interactive)
                        * (weight_gate + weight_interactive)
                        >= (interactive_dispatches + gate_dispatches) * weight_interactive,
                "Interactive got {interactive_dispatches} of {} dispatches by {} s, under \
                 {weight_interactive}/{} of them less one round",
                interactive_dispatches + gate_dispatches,
                wave_ms / 1_000,
                weight_gate + weight_interactive
            );
        }
        let total: u64 = interactive
            .iter()
            .map(|(operation, cores)| cores * fleet.runtimes[operation] / 1_000)
            .sum();
        assert_eq!(
            fleet.completed_core_s(&interactive, all_done_end),
            total,
            "all Interactive work completes by 3,600 s"
        );
        let last_shard_ms = fleet
            .heads
            .iter()
            .filter_map(|&shard| fleet.head_start(shard))
            .map(|(_, started_ms)| started_ms - fleet.started_ms)
            .max();
        assert!(
            last_shard_ms.is_some_and(|last| last <= wave_ends[1]),
            "the last shard started at {last_shard_ms:?} ms, after the two-wave bound"
        );
    }

    /// The `gang#97` Gate shard cohort: 24 whole-worker shards learned at 600 s on 13 saturated
    /// workers, with a placeable Gate backlog refilling every freed slot. The fleet hold limit
    /// (drainable workers minus one: 12) is the only cap, so the 12 earliest-draining workers
    /// each start a shard the moment they drain and the other 12 shards follow as those finish:
    /// two waves, the last shard starting no later than the 12th drain plus one shard runtime.
    #[test]
    fn gate_shards_start_in_two_waves() {
        let mut fleet = DrainFleet::shards();
        let holds = fleet.workers.len() - 1;
        let waves = u64::try_from(SHARDS.div_ceil(holds)).expect("fits u64");
        assert_eq!((holds, waves), (12, 2));
        fleet.run_until(fleet.started_ms + 2 * 3_600_000);
        let order = drain_order();
        for &worker in &order[..holds] {
            let key = fleet.workers[worker];
            let first_ms = fleet
                .heads
                .iter()
                .filter_map(|&head| fleet.head_start(head))
                .filter_map(|(started_on, at_ms)| (started_on == key).then_some(at_ms))
                .min();
            let drain_ms = fleet.started_ms + filler_ms(worker, DRAIN_FILLERS);
            assert_eq!(
                first_ms,
                Some(drain_ms),
                "worker {worker} starts a shard when it drains"
            );
        }
        let first_wave_ms = filler_ms(order[holds - 1], DRAIN_FILLERS);
        let bound_ms = fleet.started_ms + first_wave_ms + (waves - 1) * SHARD_MS;
        for (index, &shard) in fleet.heads.iter().enumerate() {
            let (_, started_ms) = fleet.head_start(shard).expect("shard started");
            assert!(
                started_ms <= bound_ms,
                "shard {index} started at {} s, after the {} s bound",
                (started_ms - fleet.started_ms) / 1_000,
                (bound_ms - fleet.started_ms) / 1_000
            );
        }
    }

    /// The review's scenario: same-tier heads on three 15-core workers (hold limit 2). The older,
    /// a 15-core head, pins the worker that drains at 340 s; the younger pins one learned to drain
    /// at 600 s, which frees at 100 s while same-tier work waits. The older head starts there at
    /// 100 s, whatever the younger head's size, and the younger one takes the older's pin.
    #[test]
    fn early_capacity_goes_to_the_older_same_tier_head() {
        for younger_cores in [1, 15] {
            let history = [("w1", 340_000), ("w2", 600_000), ("w3", 900_000)]
                .map(|(name, runtime_ms)| (format!("//compress:{name}"), "Block", runtime_ms));
            let mut fleet = DrainFleet::with_history(&history);
            for (name, runtime_ms) in [("w1", 340_000), ("w2", 100_000), ("w3", 900_000)] {
                fleet.add_worker();
                let request = drain_request(
                    &format!("operations/block-{name}"),
                    &format!("//compress:{name}"),
                    "Block",
                    10,
                    (property::CPU_COUNT, 15),
                );
                fleet.submit(request, runtime_ms);
            }
            let [w1, w2] = [0, 1].map(|index| fleet.workers[index]);
            let older = fleet.submit_head_with("operations/older", 100, (property::CPU_COUNT, 15));
            let younger = fleet.submit_head_with(
                "operations/younger",
                100,
                (property::CPU_COUNT, younger_cores),
            );
            for index in 0..30 {
                let request = drain_request(
                    &format!("operations/backlog-{index}"),
                    "//compress:backlog",
                    "Backlog",
                    100,
                    (property::CPU_COUNT, 1),
                );
                fleet.submit(request, 600_000);
            }
            fleet.run_until(fleet.started_ms + 99_999);
            assert_eq!(
                (fleet.pinned(older), fleet.pinned(younger)),
                (Some(w1), Some(w2)),
                "{younger_cores}-core younger head"
            );
            fleet.run_until(fleet.started_ms + 100_000);
            assert_eq!(
                fleet.head_start(older),
                Some((w2, fleet.started_ms + 100_000)),
                "the older head takes the capacity that freed early ({younger_cores}-core younger)"
            );
            assert_eq!(fleet.pinned(younger), Some(w1));
            assert_eq!(
                fleet.sim.headroom[PriorityTier::Interactive.dispatch_index()].compressed,
                1
            );
            fleet.run_until(fleet.started_ms + 340_000);
            let (_, younger_start) = fleet.head_start(younger).expect("younger head started");
            assert!(
                younger_start > fleet.started_ms + 100_000,
                "the older head starts first ({younger_cores}-core younger)"
            );
        }
    }

    /// The review's eviction scenario on four workers (hold limit 3): a Gate head and two
    /// Interactive heads hold the drains at 100, 200 and 300 s. A second Gate head ages: with
    /// three slots Gate's share is two and Interactive's one, so the youngest Interactive hold,
    /// beyond that share, gives way and Gate pins its drain, while the Interactive tier's first
    /// keeps its own; no Interactive head is left ranking ahead of a holder.
    #[test]
    fn a_gate_eviction_keeps_the_interactive_first_hold() {
        let drains = [100_000, 200_000, 300_000, 400_000];
        let history =
            drains.map(|runtime_ms| (format!("//evict:{runtime_ms}"), "Block", runtime_ms));
        let mut fleet = DrainFleet::with_history(&history);
        for runtime_ms in drains {
            fleet.add_worker();
            let request = drain_request(
                &format!("operations/block-{runtime_ms}"),
                &format!("//evict:{runtime_ms}"),
                "Block",
                10,
                (property::CPU_COUNT, 15),
            );
            fleet.submit(request, runtime_ms);
        }
        let [w1, w2, w3] = [0, 1, 2].map(|index| fleet.workers[index]);
        let gate = fleet.submit_head("operations/gate");
        let interactive = ["first", "extra"].map(|name| {
            fleet.submit_head_with(
                &format!("operations/interactive-{name}"),
                100,
                (property::CPU_MILLICORES, HEAD_MILLICORES),
            )
        });
        fleet.run_until(fleet.started_ms + 30_000);
        assert_eq!(
            [gate, interactive[0], interactive[1]].map(|head| fleet.pinned(head)),
            [Some(w1), Some(w2), Some(w3)],
            "every aged head holds within one scan"
        );
        let late_gate = fleet.submit_head("operations/late-gate");
        fleet.run_until(fleet.started_ms + 60_000);
        assert_eq!(
            [late_gate, interactive[0], interactive[1]].map(|head| fleet.pinned(head)),
            [Some(w3), Some(w2), None]
        );
    }

    /// Projections never precede now, so the older head's worker, past its learned drain but
    /// within the overdue horizon, projects to free now, as does the younger head's worker when it
    /// actually frees. The worker the older head fits now wins the tie: it starts there at 370 s
    /// instead of waiting for its own worker's late attempt to end at 500 s.
    #[test]
    fn free_capacity_beats_a_drain_due_now() {
        let history = [("w1", 340_000), ("w2", 600_000), ("w3", 900_000)]
            .map(|(name, runtime_ms)| (format!("//due:{name}"), "Block", runtime_ms));
        let mut fleet = DrainFleet::with_history(&history);
        for (name, runtime_ms) in [("w1", 500_000), ("w2", 370_000), ("w3", 900_000)] {
            fleet.add_worker();
            let request = drain_request(
                &format!("operations/block-{name}"),
                &format!("//due:{name}"),
                "Block",
                10,
                (property::CPU_COUNT, 15),
            );
            fleet.submit(request, runtime_ms);
        }
        let [w1, w2] = [0, 1].map(|index| fleet.workers[index]);
        let older = fleet.submit_head_with("operations/older", 100, (property::CPU_COUNT, 15));
        let younger = fleet.submit_head_with("operations/younger", 100, (property::CPU_COUNT, 15));
        for index in 0..30 {
            let request = drain_request(
                &format!("operations/backlog-{index}"),
                "//due:backlog",
                "Backlog",
                100,
                (property::CPU_COUNT, 1),
            );
            fleet.submit(request, 600_000);
        }
        fleet.run_until(fleet.started_ms + 369_999);
        assert_eq!(
            (fleet.pinned(older), fleet.pinned(younger)),
            (Some(w1), Some(w2))
        );
        fleet.run_until(fleet.started_ms + 370_000);
        assert_eq!(
            fleet.head_start(older),
            Some((w2, fleet.started_ms + 370_000)),
            "the older head takes the worker it fits now over its own, due now"
        );
        assert_eq!(fleet.pinned(younger), Some(w1));
    }

    /// A worker whose attempt outlived its learned mean still projects a drain, within the
    /// overdue horizon, so it ranks ahead of a worker learned to drain later.
    #[test]
    fn late_attempt_keeps_its_worker_earliest() {
        let history = [("b", 200_000), ("c", 300_000), ("a", 60_000)]
            .map(|(name, runtime_ms)| (format!("//late:{name}"), "Block", runtime_ms));
        let mut fleet = DrainFleet::with_history(&history);
        // Assigned first, `b` ranks first for placement.
        for (name, runtime_ms) in [("b", 200_000), ("c", 300_000), ("a", 80_000)] {
            fleet.add_worker();
            let request = drain_request(
                &format!("operations/block-{name}"),
                &format!("//late:{name}"),
                "Block",
                10,
                (property::CPU_COUNT, 15),
            );
            fleet.submit(request, runtime_ms);
        }
        let a = fleet.workers[2];
        fleet.run_until(fleet.started_ms + 70_000);
        let head = fleet.submit_head("operations/head");
        assert_eq!(
            fleet.pinned(head),
            Some(a),
            "`a` is 10 s past its 60 s mean, due now; `b` drains at 200 s"
        );
        fleet.run_until(fleet.started_ms + 80_000);
        assert_eq!(fleet.head_start(head), Some((a, fleet.started_ms + 80_000)));
        fleet.sim.run_to_quiescence();
    }

    /// A hold whose worker overruns its projected drain moves to a worker firmly projected to drain
    /// sooner, never to one only guessed to free now.
    #[test]
    fn an_overrun_hold_moves_to_the_sooner_drain() {
        let history = [("a", 60_000), ("b", 120_000), ("c", 300_000)]
            .map(|(name, runtime_ms)| (format!("//overrun:{name}"), "Block", runtime_ms));
        let mut fleet = DrainFleet::with_history(&history);
        // `a` and `b` overrun their learned runtimes; `c` does not.
        for (name, runtime_ms) in [("a", 600_000), ("b", 400_000), ("c", 300_000)] {
            fleet.add_worker();
            let request = drain_request(
                &format!("operations/block-{name}"),
                &format!("//overrun:{name}"),
                "Block",
                10,
                (property::CPU_COUNT, 15),
            );
            fleet.submit(request, runtime_ms);
        }
        let [a, c] = [0, 2].map(|index| fleet.workers[index]);
        let head = fleet.submit_head("operations/head");
        assert_eq!(fleet.pinned(head), Some(a), "`a` is learned to drain first");

        // At 120 s `a` is past every learned bound and guessed to run another 60 s, while `b`, at
        // its 120 s mean, is only guessed to free now: no firm fit is sooner, so the hold stays.
        fleet.run_until(fleet.started_ms + 120_000);
        assert_eq!(fleet.pinned(head), Some(a), "`b` frees now only by guess");
        let repinned =
            |fleet: &DrainFleet| fleet.sim.headroom[PriorityTier::Gate.dispatch_index()].repinned;
        assert_eq!(repinned(&fleet), 0);

        // `a`'s guess keeps drifting while `c` drains firmly at 300 s; once the guess passes it,
        // the hold moves to `c`, and `b`, overrun too, never lures it.
        fleet.run_until(fleet.started_ms + 299_999);
        assert_eq!(
            (fleet.pinned(head), repinned(&fleet)),
            (Some(c), 1),
            "the hold moves once, to the firm drain"
        );
        fleet.run_until(fleet.started_ms + 300_000);
        assert_eq!(
            fleet.head_start(head),
            Some((c, fleet.started_ms + 300_000)),
            "the head still takes the first worker that frees"
        );
        fleet.sim.run_to_quiescence();
    }

    fn easy_fixture(learned_short_job: bool) -> (Sim, WorkerKey, OperationKey, AttemptId) {
        easy_fixture_with_policy(learned_short_job, 200, Duration::from_secs(20))
    }

    fn easy_fixture_with_policy(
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

    fn easy_fixture_with_timeouts(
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

    fn backfill_request(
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

    fn submit_backfill(sim: &mut Sim, name: &str, mnemonic: &str, priority: i32) -> OperationKey {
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
        assert!(!eligible_holder || !sim.effects.iter().any(|effect| matches!(effect, Effect::AssignWorker { operation: key, backfill: Some(gang_scheduler::BackfillKind::Speculative { .. }), .. } if *key == operation)), "an eligible holder must not grant a lease");
        sim.check_attempt_indices("backfill arrival");
        operation
    }

    fn lease(sim: &Sim, operation: OperationKey) -> Option<gang_scheduler::BackfillLease> {
        let attempts = sim.scheduler.attempts();
        attempts
            .get(attempts.active_for_operation(operation)?)?
            .backfill_lease()
    }

    #[test]
    fn releasing_hold_without_successor_disarms_backfill_without_preempting() {
        let (mut sim, _, head, _) = easy_fixture(true);
        let short = submit_backfill(&mut sim, "operations/released-lease", "ShortBackfill", 100);
        let old = lease(&sim, short).expect("speculative assignment");
        sim.cancel_operation(head);
        assert!(sim.scheduler.queue().headroom(0).is_none());
        assert!(lease(&sim, short).is_none());
        sim.advance_to_tick(old.shadow);
        sim.action_timer_sweep();
        assert!(
            !sim.effects
                .iter()
                .any(|effect| matches!(effect, Effect::KillWorker { .. }))
        );
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(short)
                .is_some()
        );
        assert!(
            !sim.effects
                .iter()
                .any(|effect| matches!(effect, Effect::BackfillPreemptions { .. }))
        );
    }

    #[test]
    fn a_late_blocker_grants_no_lease() {
        let (mut sim, _, _, _) = easy_fixture(true);
        sim.advance_clock(13_000, false);
        let fill = submit_backfill(&mut sim, "operations/after-mean", "ShortBackfill", 100);
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(fill)
                .is_none(),
            "the blocker outlived its 12 s mean, so the head's projected fit rests on a guess"
        );
        let (holder, _) = sim.scheduler.queue().headroom(0).expect("hold");
        assert_eq!(sim.scheduler.queue().backfill_shadow(0, holder), None);
    }

    #[test]
    fn a_late_successor_keeps_inherited_lease_deadlines() {
        let (mut sim, worker, _, _) = easy_fixture_with_policy(true, 100, Duration::from_secs(20));
        let quick = sim
            .execute_request(backfill_request("operations/quick", "Quick", 200, 20))
            .expect("Gate passes the Interactive hold");
        assert_eq!(running_attempt(&sim, quick).0, worker);
        let fill = submit_backfill(&mut sim, "operations/leased", "ShortBackfill", 10);
        let old = lease(&sim, fill).expect("a lease up to the blocker's 12 s mean");
        sim.advance_clock(2_000, false);
        // The Gate head would fit once the quick attempt, now past its 1.6 s mean, ends at its
        // 4.095 s p90 bound; only the blocker and the lease, both on time at 12 s, back a shadow.
        let gate = sim
            .execute_request(headroom_request("operations/late-successor", 200, 20))
            .expect("Gate queues");
        let (holder, pinned) = sim.scheduler.queue().headroom(0).expect("Gate hold");
        assert_eq!((holder.key, pinned), (gate, worker));
        assert_eq!(
            lease(&sim, fill),
            Some(gang_scheduler::BackfillLease {
                holder: gate,
                shadow: old.shadow,
            }),
            "a guess about the late attempt must not pull the inherited deadline in"
        );
        assert_eq!(
            sim.scheduler.queue().backfill_shadow(0, holder),
            Some(old.shadow),
            "the shadow comes from the on-time blocker and lease alone"
        );
    }

    #[test]
    fn gate_displacement_transfers_the_lease_without_extending_it() {
        let (mut sim, worker, head, _) =
            easy_fixture_with_policy(true, 100, Duration::from_secs(20));
        let short = submit_backfill(&mut sim, "operations/inherited-lease", "ShortBackfill", 10);
        let old = lease(&sim, short).expect("speculative assignment");
        assert_eq!(old.holder, head);
        sim.advance_clock(1_000, false);
        let gate = sim
            .execute_request(headroom_request("operations/displacing-gate", 200, 60))
            .expect("Gate queues");
        assert_eq!(sim.scheduler.queue().headroom(0).unwrap().0.key, gate);
        let new = lease(&sim, short).expect("lease still protects the Gate holder");
        assert_eq!(new.holder, gate);
        assert!(new.shadow <= old.shadow);
        let (_, attempt) = running_attempt(&sim, short);
        sim.advance_to_tick(new.shadow);
        sim.action_timer_sweep();
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { worker: key, attempt_id, .. } if *key == worker && *attempt_id == attempt)));
    }

    #[test]
    fn the_last_completed_lease_allows_a_fresh_shadow() {
        let (mut sim, worker, head, _) =
            easy_fixture_with_policy(true, 100, Duration::from_secs(20));
        let first = submit_backfill(&mut sim, "operations/first-lease", "ShortBackfill", 100);
        let old = lease(&sim, first).expect("first lease");
        let (_, attempt_id) = running_attempt(&sim, first);
        sim.advance_clock(1_000, false);
        let ordinary =
            submit_backfill(&mut sim, "operations/later-blocker", "OriginalBlocker", 200);
        assert!(lease(&sim, ordinary).is_none());
        assert_eq!(running_attempt(&sim, ordinary).0, worker);
        assert_eq!(lease(&sim, first), Some(old));
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            "first lease completed",
            true,
        );
        let second = submit_backfill(&mut sim, "operations/new-shadow", "ShortBackfill", 100);
        let next = lease(&sim, second).expect("fresh projection");
        assert_eq!(next.holder, head);
        assert_eq!(next.shadow, old.shadow + Duration::from_secs(1));
    }

    #[test]
    fn unprojectable_successor_inherits_deadlines_but_cannot_grant_new_leases() {
        let (mut sim, worker, _, _) = easy_fixture_with_policy(true, 100, Duration::from_secs(20));
        let first = submit_backfill(&mut sim, "operations/first", "ShortBackfill", 10);
        let old = lease(&sim, first).expect("original lease");
        let unknown = submit_backfill(&mut sim, "operations/uncertain-blocker", "UnknownGate", 200);
        assert_eq!(running_attempt(&sim, unknown).0, worker);

        let gate = sim
            .execute_request(headroom_request("operations/unknown-drain", 200, 60))
            .unwrap();
        let (holder, pinned) = sim.scheduler.queue().headroom(0).unwrap();
        assert_eq!((holder.key, pinned), (gate, worker));
        let inherited = lease(&sim, first).expect("inherited lease");
        assert_eq!((inherited.holder, inherited.shadow), (gate, old.shadow));
        assert_eq!(sim.scheduler.queue().backfill_shadow(0, holder), None);

        let new = submit_backfill(&mut sim, "operations/no-projection", "ShortBackfill", 100);
        assert!(sim.scheduler.attempts().active_for_operation(new).is_none());
    }

    #[test]
    fn speculative_offers_keep_the_ack_timeout_and_the_reservation() {
        let ack_timeout = Duration::from_secs(3);
        let (mut sim, worker, _, blocker) =
            easy_fixture_with_timeouts(true, 200, Duration::from_secs(20), ack_timeout);
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Accept {
                attempt_id: blocker,
            },
            "original blocker acknowledged",
            true,
        );
        let fill = submit_backfill(
            &mut sim,
            "operations/unacknowledged-fill",
            "ShortBackfill",
            100,
        );
        let initial = lease(&sim, fill).expect("speculative assignment");
        let (_, attempt) = running_attempt(&sim, fill);
        let reserved = sim
            .scheduler
            .workers()
            .get(worker)
            .unwrap()
            .ledger
            .reserved();
        sim.advance_to_tick(sim.now().tick + ack_timeout);
        assert!(sim.now().tick < initial.shadow);
        sim.action_timer_sweep();
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { attempt_id, reason: gang_scheduler::KillReason::AckTimeout, .. } if *attempt_id == attempt)));
        assert!(sim.effects.iter().any(|effect| matches!(
            effect,
            Effect::BackfillPreemptions {
                reason: gang_scheduler::BackfillStop::AckTimeout,
                count: 1
            }
        )));
        assert_eq!(
            sim.scheduler
                .workers()
                .get(worker)
                .unwrap()
                .ledger
                .reserved(),
            reserved
        );
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Decline {
                attempt_id: attempt.clone(),
                reason: DeclineReason::Draining,
            },
            "unacknowledged offer declined",
            true,
        );
        assert_ne!(running_attempt(&sim, fill).1, attempt);
        assert!(
            lease(&sim, fill).is_some(),
            "an unacknowledged offer must not spend the speculative chance"
        );
    }

    #[test]
    fn easy_backfill_improves_utilization_without_moving_head_start() {
        let run = |known| {
            let (mut sim, worker, head, blocker) = easy_fixture(known);
            let started = sim.tick_ms;
            let long = submit_backfill(&mut sim, "operations/long", "LongBackfill", 100);
            assert!(
                sim.scheduler
                    .attempts()
                    .active_for_operation(long)
                    .is_none()
            );
            let mut busy_gib_ms = 0;
            for (index, priority) in [100, 100, 100, 10].into_iter().enumerate() {
                let candidate = submit_backfill(
                    &mut sim,
                    &format!("operations/short-{index}"),
                    "ShortBackfill",
                    priority,
                );
                let active = sim
                    .scheduler
                    .attempts()
                    .active_for_operation(candidate)
                    .is_some();
                sim.advance_clock(2_000, false);
                if active {
                    let (_, attempt) = running_attempt(&sim, candidate);
                    busy_gib_ms += 8 * 2_000;
                    release_compute(&mut sim, worker, attempt);
                }
            }
            sim.advance_clock(4_000, false);
            release_compute(&mut sim, worker, blocker);
            let active = sim
                .scheduler
                .attempts()
                .active_for_operation(head)
                .expect("head starts when the original blocker clears");
            let dispatched = sim
                .scheduler
                .attempts()
                .get(active)
                .expect("head attempt")
                .dispatched_at
                .tick;
            assert_eq!(
                dispatched,
                Tick::from_elapsed(Duration::from_millis(started + 12_000))
            );
            busy_gib_ms
        };
        assert_eq!(
            run(false),
            0,
            "unknown runtimes preserve the no-backfill baseline"
        );
        assert_eq!(
            run(true),
            64_000,
            "four short fills add 64 GiB seconds without delaying the head"
        );
    }

    #[test]
    fn easy_pending_state_identifies_the_holder_and_counts_the_decision() {
        let (mut sim, worker, _head, _blocker) = easy_fixture(false);
        submit_backfill(&mut sim, "operations/waits-for-hold", "ShortBackfill", 100);
        sim.scheduler.actions(
            ListingLimits {
                running: 0,
                queued: 2,
            },
            &mut sim.view,
        );
        assert!(sim.view.queued.iter().any(|row| {
            row.info.op == "operations/waits-for-hold" && matches!(
                &row.pending_reason,
                Some(gang_spi::PendingReason::HeldBy { operation }) if operation.as_str() == "operations/easy-head"
            )
        }));
        assert!(
            sim.scheduler
                .queue()
                .pending_cells()
                .any(|(tier, reason, count, _)| {
                    tier == PriorityTier::Interactive && reason == "held_by" && count == 1
                })
        );
        sim.advance_clock(1_000, false);
        let now = sim.now();
        sim.scheduler.snapshot(now, &mut sim.snap);
        let worker_id = &sim.scheduler.workers().get(worker).expect("worker").id;
        let hold = sim
            .snap
            .workers
            .iter()
            .find(|record| &record.id == worker_id)
            .and_then(|record| record.placement.headroom.as_ref())
            .expect("worker reports its hold");
        assert_eq!(hold.operation.as_str(), "operations/easy-head");
        assert_eq!(hold.tier, gang_spi::HeadroomTier::Gate);
        assert_eq!(hold.age, Duration::from_secs(1));
    }

    #[test]
    fn easy_backfill_does_not_slide_when_an_attempt_overruns() {
        let (mut sim, worker, head, blocker) = easy_fixture(true);
        let short = submit_backfill(&mut sim, "operations/mispredicted", "ShortBackfill", 100);
        let (_, overrun) = running_attempt(&sim, short);
        sim.advance_clock(12_000, false);
        release_compute(&mut sim, worker, blocker);
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(head)
                .is_none()
        );
        let late = submit_backfill(&mut sim, "operations/late", "ShortBackfill", 100);
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(late)
                .is_none(),
            "the original reservation cutoff cannot slide"
        );

        sim.action_timer_sweep();
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == overrun)), "the overrun is killed at the original shadow");
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(head)
                .is_none(),
            "kill is not cleanup"
        );
        let wasted = Duration::from_secs(7);
        release_overrun_compute(&mut sim, worker, head, &overrun, wasted);
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(late)
                .is_none()
        );
        sim.cancel_operation(late);
        let mut next_blocker = headroom_request("operations/next-blocker", 200, 32);
        next_blocker.mnemonic = Some(Mnemonic::try_new("OriginalBlocker").expect("mnemonic"));
        let next_blocker = sim.execute_request(next_blocker).expect("next blocker");
        assert_eq!(
            sim.scheduler
                .queue()
                .headroom(0)
                .expect("blocker hold")
                .0
                .key,
            next_blocker
        );
        let next_head = sim
            .execute_request(headroom_request("operations/next-head", 200, 60))
            .expect("next head");

        sim.deliver_worker_event(
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id: overrun,
                status: CompletionStatus::Failed(WorkerFailure {
                    code: WorkerFailureCode::Permanent(1),
                    message: String::new(),
                    details: Vec::new(),
                }),
                execution_timestamps: None,
            }),
            "speculative release",
            true,
        );
        assert!(
            sim.effects
                .iter()
                .any(|effect| matches!(effect, Effect::BackfillWastedCpu(cpu) if *cpu == wasted))
        );
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::NotifyWatchers { operation, event: OperationUpdate::Preempted } if *operation == short)));

        assert_speculation_cap(&mut sim, worker, head, next_blocker, next_head, short);
    }

    fn release_overrun_compute(
        sim: &mut Sim,
        worker: WorkerKey,
        head: OperationKey,
        overrun: &AttemptId,
        wasted: Duration,
    ) {
        sim.advance_clock(2_000, false);
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: overrun.clone(),
                usage: AttemptUsage {
                    cpu_time: Some(wasted),
                    ..AttemptUsage::default()
                },
                kill: None,
                side_channel_memory_failure: false,
                deadline_exceeded: false,
            }),
            "speculative cleanup",
            true,
        );
        assert_eq!(
            running_attempt(sim, head).0,
            worker,
            "the head dispatches as soon as the overrun releases compute"
        );
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::BackfillHeadStarted { overrun, .. } if *overrun == Duration::from_secs(2))));
    }

    fn assert_speculation_cap(
        sim: &mut Sim,
        worker: WorkerKey,
        head: OperationKey,
        next_blocker: OperationKey,
        next_head: OperationKey,
        short: OperationKey,
    ) {
        let (_, head_attempt) = running_attempt(sim, head);
        release_compute(sim, worker, head_attempt);
        assert_eq!(running_attempt(sim, next_blocker).0, worker);
        assert_eq!(
            sim.scheduler.queue().headroom(0).expect("new hold").0.key,
            next_head
        );

        let fresh = submit_backfill(sim, "operations/fresh-fill", "ShortBackfill", 100);
        assert_eq!(running_attempt(sim, fresh).0, worker);
        let (_, fresh_attempt) = running_attempt(sim, fresh);
        release_compute(sim, worker, fresh_attempt);
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(short)
                .is_none(),
            "a preempted action cannot take another speculative lease after reaching the cap"
        );
    }

    #[test]
    fn easy_backfill_fences_after_an_earlier_upload_timeout() {
        let (mut sim, worker, _, _) = easy_fixture_with_policy(true, 200, Duration::from_secs(3));
        let short = submit_backfill(&mut sim, "operations/upload-stalls", "ShortBackfill", 100);
        let (_, attempt) = running_attempt(&sim, short);
        release_compute(&mut sim, worker, attempt.clone());
        sim.advance_clock(3_000, false);
        sim.action_timer_sweep();
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == attempt)));

        sim.advance_clock(9_000, false);
        sim.action_timer_sweep();
        assert!(sim.scheduler.workers().get(worker).is_some());
        assert!(!sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == attempt)));

        let grace = sim.scheduler.policy().actions.backfill_cleanup_grace();
        sim.advance_clock(
            u64::try_from(grace.as_millis()).expect("finite grace"),
            false,
        );
        sim.action_timer_sweep();
        assert!(sim.scheduler.workers().get(worker).is_none());
    }

    #[test]
    fn higher_tier_admission_does_not_extend_or_inherit_a_backfill_lease() {
        let (mut sim, worker, head, blocker) =
            easy_fixture_with_policy(true, 100, Duration::from_secs(20));
        let short = submit_backfill(&mut sim, "operations/leased", "ShortBackfill", 10);
        let (_, leased) = running_attempt(&sim, short);
        sim.advance_clock(12_000, false);
        sim.action_timer_sweep();
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == leased)));

        let gate = submit_backfill(&mut sim, "operations/ordinary-gate", "UnlearnedGate", 200);
        let (_, gate_attempt) = running_attempt(&sim, gate);
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::AssignWorker { operation, backfill: None, .. } if *operation == gate)));
        release_compute(&mut sim, worker, blocker);
        release_compute(&mut sim, worker, leased);
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(head)
                .is_none()
        );
        release_compute(&mut sim, worker, gate_attempt);
        assert_eq!(running_attempt(&sim, head).0, worker);
    }

    #[test]
    fn speculative_assignments_preserve_the_background_dispatch_bound() {
        let (mut sim, worker, _, _) = easy_fixture(true);
        let name = "operations/first-gate-fill";
        let request = backfill_request(name, "ShortBackfill", 200, 28);
        let first = sim.execute_request(request).expect("first fill");
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::AssignWorker { operation, backfill: Some(gang_scheduler::BackfillKind::Speculative { .. }), .. } if *operation == first)));
        let background = submit_backfill(&mut sim, "operations/credited-bg", "ShortBackfill", 10);
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(background)
                .is_none()
        );
        for (priority, count) in [(200, 16), (100, 6)] {
            for index in 0..count {
                submit_backfill(
                    &mut sim,
                    &format!("operations/credited-{priority}-{index}"),
                    "ShortBackfill",
                    priority,
                );
            }
        }
        let mut running = VecDeque::from([running_attempt(&sim, first).1]);
        let mut assignments = 0;
        while let Some(attempt) = running.pop_front() {
            release_compute(&mut sim, worker, attempt);
            for effect in &sim.effects {
                let Effect::AssignWorker {
                    operation,
                    attempt_id,
                    backfill,
                    ..
                } = effect
                else {
                    continue;
                };
                assert!(matches!(
                    backfill,
                    Some(gang_scheduler::BackfillKind::Speculative { .. })
                ));
                if *operation == background {
                    assert!(
                        assignments > 0,
                        "use the weighted quantum before Background"
                    );
                    return;
                }
                assignments += 1;
                assert!(
                    assignments <= 13,
                    "Background waited past the weighted bound"
                );
                running.push_back(attempt_id.clone());
            }
        }
        panic!("credited Background never dispatched while backfill was active");
    }

    #[test]
    fn easy_backfill_fences_a_connected_worker_that_never_cleans_up() {
        let (mut sim, worker, head, blocker) = easy_fixture(true);
        let short = submit_backfill(&mut sim, "operations/never-finishes", "ShortBackfill", 100);
        let (_, overrun) = running_attempt(&sim, short);
        sim.advance_clock(12_000, false);
        release_compute(&mut sim, worker, blocker);
        sim.action_timer_sweep();
        assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == overrun)));
        let grace = sim.scheduler.policy().actions.backfill_cleanup_grace();
        sim.advance_clock(
            u64::try_from(grace.as_millis()).expect("finite grace") - 1,
            false,
        );
        sim.action_timer_sweep();
        assert!(sim.scheduler.workers().get(worker).is_some());
        sim.advance_clock(1, false);
        sim.action_timer_sweep();
        assert!(
            sim.effects.iter().any(
                |effect| matches!(effect, Effect::CloseWorker { worker: key } if *key == worker)
            )
        );
        assert!(sim.scheduler.workers().get(worker).is_none());
        let replacement = sim
            .register_new_worker(
                0,
                Arc::new(InstanceId::try_new("i-easy-replacement").expect("instance")),
                false,
                false,
                None,
            )
            .expect("replacement");
        assert_eq!(running_attempt(&sim, head).0, replacement);
    }

    #[test]
    fn headroom_ranks_drain_last_under_gate_stream() {
        let (mut sim, blockers) = occupied_headroom_fleet();
        let head = sim
            .execute_request(headroom_request("operations/interactive-drain", 100, 60))
            .expect("interactive");
        let (_, pinned) = sim.scheduler.queue().headroom(0).expect("interactive hold");
        for index in 0..8 {
            sim.advance_clock(1_000, false);
            let gate = sim
                .execute_request(headroom_request(
                    &format!("operations/gate-{index}"),
                    200,
                    6,
                ))
                .expect("incoming gate");
            let (worker, attempt) = running_attempt(&sim, gate);
            if worker != pinned {
                release_compute(&mut sim, worker, attempt);
            }
        }
        let (_, blocker) = blockers
            .into_iter()
            .find(|(worker, _)| *worker == pinned)
            .expect("blocker");
        release_compute(&mut sim, pinned, blocker);
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(head)
                .is_some(),
            "gate arrivals prevented the pinned head dispatching when its original blocker cleared at 8s"
        );
        sim.run_to_quiescence();
    }

    #[test]
    fn losing_the_unheld_worker_never_hands_the_held_worker_to_a_requeued_peer() {
        let mut sim = Sim::new(93, headroom_catalog(), headroom_policy(93));
        let blockers = occupy_headroom_workers(&mut sim, "i-f0", 2);
        let head = sim
            .execute_request(headroom_request("operations/head", 100, 60))
            .expect("head");
        let (_, pinned) = sim.scheduler.queue().headroom(0).expect("eager hold");
        let (other, _) = blockers
            .into_iter()
            .find(|(worker, _)| *worker != pinned)
            .expect("unheld worker");
        let mut peers = Vec::new();
        for index in 0..2 {
            let name = format!("operations/peer-{index}");
            peers.push(
                sim.execute_request(headroom_request(&name, 100, 8))
                    .expect("peer"),
            );
        }
        let background = sim
            .execute_request(headroom_request("operations/background", 10, 20))
            .expect("background waits: the head keeps its credit and the other worker is full");
        peers.push(
            sim.execute_request(headroom_request("operations/peer-2", 100, 8))
                .expect("the last peer spends the head's credit"),
        );
        for &peer in &peers {
            assert_eq!(running_attempt(&sim, peer).0, other);
        }
        assert!(
            sim.scheduler
                .attempts()
                .active_for_operation(background)
                .is_none()
        );

        sim.lose_worker(other);

        assert_eq!(
            running_attempt(&sim, background).0,
            pinned,
            "the hold yields to credited Background work once its worker is the fleet's only one"
        );
        for &peer in &peers {
            assert!(
                sim.scheduler
                    .attempts()
                    .active_for_operation(peer)
                    .is_none(),
                "a requeued peer took the worker its tier's head holds"
            );
        }
        let hold = sim
            .scheduler
            .queue()
            .headroom(0)
            .map(|(entry, worker)| (entry.key, worker));
        assert_eq!(hold, Some((head, pinned)));
        sim.run_to_quiescence();
    }

    fn verify_bounded_drain_under_randomized_gate_backfill(seed: u64) {
        let mut rng = Rng::from_seed(seed);
        let (mut sim, blockers) = occupied_headroom_fleet();
        let head = sim
            .execute_request(headroom_request("operations/soak-drain", 100, 60))
            .expect("interactive head");
        let (_, pinned) = sim.scheduler.queue().headroom(0).expect("pinned worker");
        let mut gates = Vec::new();
        let horizon = rng.range_u64(130_000, 240_000);
        while sim.tick_ms < horizon {
            let elapsed = rng.range_u64(4_000, 12_000).min(horizon - sim.tick_ms);
            sim.advance_clock(elapsed, false);
            if gates.len() == 3 {
                let (worker, attempt) = gates.remove(rng.range(3));
                release_compute(&mut sim, worker, attempt);
            }
            let gate = sim
                .execute_request(headroom_request(
                    &format!("operations/soak-gate-{}", sim.tick_ms),
                    200,
                    rng.range_u64(4, 8),
                ))
                .expect("gate arrival");
            gates.push(running_attempt(&sim, gate));
            sim.action_timer_sweep();
        }
        let (_, blocker) = blockers
            .into_iter()
            .find(|(worker, _)| *worker == pinned)
            .expect("pinned worker's original blocker");
        release_compute(&mut sim, pinned, blocker);
        assert_eq!(
            sim.scheduler.operations().get(head).expect("head").stage,
            OperationStage::Running,
            "seed={seed}: a viable, entitled head must dispatch when its original blocker clears at {horizon}ms"
        );
        assert_eq!(running_attempt(&sim, head).0, pinned);
        sim.run_to_quiescence();
    }

    fn verify_speculation_under_cleanup_races(seed: u64) {
        let mut rng = Rng::from_seed(seed);
        let mut grants = 0;
        for race in 0..3 {
            let (mut sim, worker, head, blocker) = easy_fixture(true);
            sim.advance_clock(rng.range_u64(0, 3_000), false);
            let fill = submit_backfill(&mut sim, "operations/racing-fill", "ShortBackfill", 100);
            let Some(lease) = lease(&sim, fill) else {
                continue;
            };
            grants += 1;
            let (_, attempt) = running_attempt(&sim, fill);
            sim.advance_to_tick(lease.shadow);
            let grace = sim.scheduler.policy().actions.backfill_cleanup_grace();
            if race != 0 {
                sim.advance_clock(rng.range_u64(1, 500), false);
                sim.action_timer_sweep();
                assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::KillWorker { attempt_id, .. } if *attempt_id == attempt)));
            }
            if race == 2 {
                assert_fenced_after_late_kill(&mut sim, worker, head, &blocker, grace);
                continue;
            }
            release_compute(&mut sim, worker, blocker);
            sim.deliver_worker_event(
                worker,
                WorkerEvent::Completed(WorkerCompleted {
                    attempt_id: attempt,
                    status: CompletionStatus::Ok,
                    execution_timestamps: None,
                }),
                "successful completion racing shadow",
                true,
            );
            assert!(sim.effects.iter().any(|effect| matches!(effect, Effect::NotifyWatchers { operation, event: OperationUpdate::Completed } if *operation == fill)));
            assert!(
                !sim.effects
                    .iter()
                    .any(|effect| matches!(effect, Effect::BackfillWastedCpu(_)))
            );
            assert!(sim.now().tick <= lease.shadow + grace);
            assert_eq!(running_attempt(&sim, head).0, worker);
            sim.advance_to_tick(lease.shadow + grace);
            sim.action_timer_sweep();
            assert!(sim.scheduler.workers().get(worker).is_some());
        }
        assert_eq!(
            grants, 3,
            "seed={seed}: every race must exercise a speculative grant"
        );
    }

    fn assert_fenced_after_late_kill(
        sim: &mut Sim,
        worker: WorkerKey,
        head: OperationKey,
        blocker: &AttemptId,
        grace: Duration,
    ) {
        let attempts = sim.scheduler.attempts();
        let operation = attempts
            .get(attempts.lookup_id(blocker).unwrap())
            .unwrap()
            .operation;
        let cleanup = sim.now().tick + grace;
        sim.advance_to_tick(sim.now().tick + grace.saturating_sub(Duration::from_millis(1)));
        sim.action_timer_sweep();
        assert!(
            sim.scheduler.workers().get(worker).is_some(),
            "a late kill must receive the full cleanup grace"
        );
        sim.advance_to_tick(cleanup);
        sim.action_timer_sweep();
        assert!(sim.scheduler.workers().get(worker).is_none());
        let collateral = sim.scheduler.operations().get(operation).unwrap();
        assert_eq!(collateral.retry_counts.worker_loss, 0);
        assert_eq!(collateral.stage, OperationStage::Queued);
        let replacement = sim
            .register_new_worker(
                0,
                Arc::new(InstanceId::try_new("i-racing-replacement").unwrap()),
                false,
                false,
                None,
            )
            .unwrap();
        assert_eq!(running_attempt(sim, head).0, replacement);
    }

    #[test]
    fn randomized_multi_fleet_soak_preserves_all_invariants_and_quiesces() {
        let mut totals = SimMetrics::default();

        for seed in 1_u64..=20 {
            verify_bounded_drain_under_randomized_gate_backfill(seed);
            verify_speculation_under_cleanup_races(seed);
            totals.accumulate(&soak_seed(seed, Topology::Pairs));
        }
        for seed in 21_u64..=200 {
            totals.accumulate(&soak_seed(seed, Topology::Singletons));
        }

        assert!(totals.executes > 800, "executes={}", totals.executes);
        assert!(totals.dedups > 80, "dedups={}", totals.dedups);
        assert!(totals.assigns > 800, "assigns={}", totals.assigns);
        assert!(totals.accepts > 200, "accepts={}", totals.accepts);
        assert!(totals.declines_disk > 10);
        assert!(totals.declines_draining > 10);
        assert!(totals.executed_ok > 150);
        assert!(totals.executed_kills > 80);
        assert!(totals.completed_ok > 100);
        assert!(totals.completed_fail > 15);
        assert!(totals.cancels > 40);
        assert!(totals.worker_losses > 80);
        assert!(totals.cordons > 80);
        assert!(
            totals.replacements > 10,
            "replacements={}",
            totals.replacements
        );
        assert!(totals.retain_drains > 40);
        assert!(totals.backward_wall_jumps > 150);
        assert!(
            totals.capacity_refits > 20,
            "capacity_refits={}",
            totals.capacity_refits
        );
        assert!(
            totals.pinned_admits > 200,
            "pinned_admits={}",
            totals.pinned_admits
        );
    }

    #[derive(Clone, Copy)]
    enum Topology {
        /// Every fleet starts with two workers; registrations add more.
        Pairs,
        /// Every fleet starts with one worker and random registrations never add a second, so a
        /// hold pins its fleet's only worker until quiescence.
        Singletons,
    }

    /// Runs 500 random steps on `topology`, then quiesces.
    fn soak_seed(seed: u64, topology: Topology) -> SimMetrics {
        let mut sim = Sim::new(seed, multi_fleet_catalog(), sim_policy(seed));
        sim.vary_capacity = true;
        let workers_per_fleet = match topology {
            Topology::Pairs => 2,
            Topology::Singletons => {
                sim.fleet_worker_cap = 1;
                1
            }
        };
        for fleet_idx in 0..sim.catalog.len() {
            for slot in 0..workers_per_fleet {
                let inst = Arc::new(
                    InstanceId::try_new(format!("i-f{fleet_idx}-{slot}")).expect("instance"),
                );
                sim.register_new_worker(fleet_idx, inst, false, false, None)
                    .expect("initial register");
            }
        }
        for step in 0..500 {
            sim.rolled_out = step >= 250;
            sim.step_random();
        }
        sim.run_to_quiescence();
        sim.metrics
    }

    fn run_handoff_seed(seed: u64) {
        let catalog = multi_fleet_catalog();
        let policy = sim_policy(seed);
        let mut sim = Sim::new(seed, catalog, policy);

        for fleet_idx in 0..sim.catalog.len() {
            let shared =
                Arc::new(InstanceId::try_new(format!("i-f{fleet_idx}-0")).expect("instance"));
            let idle =
                Arc::new(InstanceId::try_new(format!("i-f{fleet_idx}-1")).expect("instance"));
            for _ in 0..2 {
                sim.register_new_worker(fleet_idx, Arc::clone(&shared), false, false, None)
                    .expect("gen register");
            }
            sim.register_new_worker(fleet_idx, idle, false, false, None)
                .expect("idle register");
        }

        for _ in 0..120 {
            sim.step_random();
        }

        let mut drain = ControllerDrain::default();
        sim.capture_pre_workers();
        let now = sim.now();
        sim.effects.clear();
        sim.scheduler
            .hand_off(now, false, &mut drain, &mut sim.effects)
            .expect("hand_off succeeds");
        sim.verify_effects("hand_off_begin", false);
        sim.check_invariants("hand_off_begin");

        assert!(!drain.complete);
        let req = sim.build_random_request();
        sim.effects.clear();
        assert_eq!(
            sim.scheduler.execute(now, req, &mut sim.effects),
            Err(ExecuteError::HandingOff)
        );
        let reg = sim.make_worker_reg(
            0,
            Arc::new(InstanceId::try_new("i-new").expect("id")),
            false,
            false,
            None,
        );
        assert_eq!(
            sim.scheduler.register(now, reg, &mut sim.effects),
            Err(RegisterError::HandingOff)
        );
        for (_, worker) in sim.scheduler.workers().workers_sorted() {
            assert!(worker.drain().is_draining() && !worker.is_available_for_dispatch());
        }
        for pair in drain.workers.windows(2) {
            assert!((&pair[0].fleet, &pair[0].instance) < (&pair[1].fleet, &pair[1].instance));
        }

        let fleet0 = sim.fleet_name(0);
        let inst0 = InstanceId::try_new("i-f0-0").expect("id");
        sim.effects.clear();
        sim.scheduler
            .set_draining(now, &fleet0, &inst0, false, &mut sim.effects)
            .expect("set_draining");
        assert!(sim.effects.is_empty());

        drain_handoff_attempts(&mut sim, seed);

        sim.effects.clear();
        let final_now = sim.now();
        sim.scheduler
            .hand_off(final_now, true, &mut drain, &mut sim.effects)
            .expect("final handoff");
        assert!(drain.workers.is_empty());
        assert!(drain.complete);
        let rehome_count = sim
            .effects
            .iter()
            .filter(|e| matches!(e, Effect::RehomeWorker { .. }))
            .count();
        assert_eq!(rehome_count, sim.scheduler.workers().worker_count());
        sim.check_invariants("handoff_complete");
    }

    fn drain_handoff_attempts(sim: &mut Sim, seed: u64) {
        for _ in 0..200 {
            let live: Vec<(WorkerKey, AttemptId, AttemptPhase)> = sim
                .scheduler
                .attempts()
                .iter()
                .map(|(_, a)| (a.worker, a.id.clone(), a.phase))
                .collect();
            if live.is_empty() {
                break;
            }
            sim.advance_clock(200, false);
            for (worker, attempt_id, phase) in live {
                if sim.scheduler.workers().get(worker).is_none() {
                    continue;
                }
                let event = quiesce_event_for(phase, attempt_id, sim.wall_ms);
                sim.capture_pre_workers();
                let step_now = sim.now();
                sim.effects.clear();
                sim.scheduler
                    .on_worker(step_now, worker, event, &mut sim.effects);
                if phase == AttemptPhase::Running {
                    assert!(
                        !sim.effects.iter().any(|e| matches!(
                            e,
                            Effect::RehomeWorker { worker: w, .. } if *w == worker
                        )),
                        "seed={seed}: worker {worker:?} rehomed early on Executed"
                    );
                }
                for e in &sim.effects {
                    if let Effect::RehomeWorker {
                        worker: w,
                        reason: RehomeReason::Idle,
                    } = e
                    {
                        assert!(sim.scheduler.attempts().worker_attempts(*w).is_empty());
                    }
                }
                sim.verify_effects("handoff_drain_step", false);
            }
            sim.check_invariants("handoff_drain_tick");
        }
    }

    #[test]
    fn adversarial_handoff_rehome_and_drain_convergence() {
        for seed in 100_u64..108 {
            run_handoff_seed(seed);
        }
    }

    fn cordon_all_named(sim: &mut Sim, names: &[&str], draining: bool) {
        for fleet_idx in 0..sim.catalog.len() {
            let fleet = sim.fleet_name(fleet_idx);
            for &inst_name in names {
                let inst = InstanceId::try_new(inst_name).expect("id");
                sim.capture_pre_workers();
                sim.effects.clear();
                let _ = sim.scheduler.set_draining(
                    sim.now(),
                    &fleet,
                    &inst,
                    draining,
                    &mut sim.effects,
                );
                sim.verify_effects("cordon_batch", false);
            }
        }
        sim.check_invariants("cordon_batch");
    }

    fn verify_even_spread_and_cordon(sim: &mut Sim) {
        let mut small_workers = Vec::new();
        for slot in 0..3 {
            let inst = Arc::new(InstanceId::try_new(format!("i-spread-{slot}")).expect("id"));
            small_workers.push(
                sim.register_new_worker(0, inst, false, false, None)
                    .expect("register"),
            );
        }
        let large_w = sim
            .register_new_worker(
                2,
                Arc::new(InstanceId::try_new("i-large-0").expect("id")),
                false,
                false,
                None,
            )
            .expect("register large");

        for i in 0..6 {
            let req = simple_request(
                &format!("operations/spread-{i}"),
                format!("spread-{i}").as_bytes(),
                100,
                false,
                None,
                None,
            );
            sim.execute_request(req).expect("execute spread");
        }
        for &wk in &small_workers {
            let w = sim.scheduler.workers().get(wk).expect("worker");
            assert_eq!(w.inflight_attempts, 2);
            assert_eq!(w.ledger.reserved().cpu_millicores, 2_000);
        }
        assert_eq!(
            sim.scheduler
                .workers()
                .get(large_w)
                .expect("large")
                .inflight_attempts,
            0
        );
        cordon_all_named(
            sim,
            &["i-spread-0", "i-spread-1", "i-spread-2", "i-large-0"],
            true,
        );
    }

    fn exec_simple(
        sim: &mut Sim,
        name: &str,
        digest: &[u8],
        priority: i32,
        skip_cache: bool,
    ) -> OperationKey {
        sim.execute_request(simple_request(
            name, digest, priority, skip_cache, None, None,
        ))
        .expect(name)
    }

    #[test]
    fn adversarial_distributed_placement_and_dedup_promotion() {
        let mut policy = sim_policy(42);
        policy.actions.cold_start.cpu_millicores = NonZeroU32::new(1_000).expect("nonzero");
        let mut sim = Sim::new(42, multi_fleet_catalog(), policy);
        verify_even_spread_and_cordon(&mut sim);

        let op1 = exec_simple(&mut sim, "operations/p1", b"d1", 100, false);
        let op2 = exec_simple(&mut sim, "operations/p2", b"d2", 10, false);
        let op3 = exec_simple(&mut sim, "operations/p3", b"d3", 100, false);
        let seq2 = sim.scheduler.operations().get(op2).expect("op2").seq;

        assert_eq!(
            exec_simple(&mut sim, "operations/p2-d1", b"d2", 100, false),
            op2
        );
        assert_eq!(sim.scheduler.operations().get(op2).expect("op2").seq, seq2);
        let order: Vec<OperationKey> = sim.scheduler.queue().global_iter().map(|q| q.key).collect();
        assert_eq!(order, vec![op1, op2, op3]);

        // Lower priority must not demote; Gate priority (250) promotes to front with CpuWeight::GATE.
        assert_eq!(
            exec_simple(&mut sim, "operations/p2-lo", b"d2", -50, false),
            op2
        );
        assert_eq!(
            sim.scheduler.operations().get(op2).expect("op2").priority,
            100
        );
        assert_eq!(
            exec_simple(&mut sim, "operations/p2-gt", b"d2", 250, false),
            op2
        );
        let op2_res = sim
            .scheduler
            .operations()
            .get(op2)
            .expect("op2")
            .reservation;
        assert_eq!(
            sim.scheduler.operations().get(op2).expect("op2").cpu_weight,
            weight_for_reservation(250, op2_res.cpu_millicores)
        );
        assert_ne!(
            exec_simple(&mut sim, "operations/p2-nc", b"d2", 250, true),
            op2
        );

        // Uncordon small workers, promote Running op1 to Gate (260), then disconnect its worker.
        // Regression for priority-ordered requeue on worker loss: op1 (priority 260) MUST take a
        // free slot on the remaining workers ahead of lower-priority (100) ops from the same host!
        cordon_all_named(&mut sim, &["i-spread-0", "i-spread-1", "i-spread-2"], false);
        assert_eq!(
            exec_simple(&mut sim, "operations/p1-gt", b"d1", 260, false),
            op1
        );
        let op1_worker = sim
            .scheduler
            .attempts()
            .active_for_operation(op1)
            .and_then(|ak| sim.scheduler.attempts().get(ak))
            .expect("op1 active attempt")
            .worker;
        sim.capture_pre_workers();
        sim.effects.clear();
        sim.scheduler
            .on_worker_lost(sim.now(), op1_worker, &mut sim.effects);
        let op1_res = sim
            .scheduler
            .operations()
            .get(op1)
            .expect("op1")
            .reservation;
        let expected_op1_weight = weight_for_reservation(260, op1_res.cpu_millicores);
        assert!(sim.effects.iter().any(|e| matches!(
            e,
            Effect::AssignWorker { operation, cpu_weight, .. }
                if *operation == op1 && *cpu_weight == expected_op1_weight
        )));
        sim.verify_effects("promoted_worker_loss", false);
        sim.check_invariants("promoted_worker_loss");
        sim.run_to_quiescence();
    }

    fn exercise_disk_shortage_decline(
        sim: &mut Sim,
        w_small: WorkerKey,
        w_large: WorkerKey,
        op: OperationKey,
    ) -> AttemptId {
        let att1 = sim
            .scheduler
            .attempts()
            .active_for_operation(op)
            .and_then(|ak| sim.scheduler.attempts().get(ak))
            .expect("att1");
        assert_eq!(att1.worker, w_small);
        let att1_id = att1.id.clone();

        sim.deliver_worker_event(
            w_small,
            WorkerEvent::Decline {
                attempt_id: att1_id,
                reason: DeclineReason::DiskShortage,
            },
            "decline_disk",
            true,
        );
        assert!(
            sim.scheduler
                .workers()
                .get(w_small)
                .expect("small")
                .has_disk_hold()
        );
        assert_eq!(
            sim.scheduler.operations().get(op).expect("op").retry_counts,
            RetryCounts::default()
        );
        let att2 = sim
            .scheduler
            .attempts()
            .active_for_operation(op)
            .and_then(|ak| sim.scheduler.attempts().get(ak))
            .expect("att2 on large");
        assert_eq!(att2.worker, w_large);
        let att2_id = att2.id.clone();

        sim.deliver_worker_event(
            w_small,
            WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                load: None,
                inflight: Vec::new(),
            },
            "clear_disk_hold",
            true,
        );
        assert!(
            !sim.scheduler
                .workers()
                .get(w_small)
                .expect("small")
                .has_disk_hold()
        );
        att2_id
    }

    #[test]
    fn adversarial_escalation_kill_floor_and_disk_shortage_cycles() {
        let mut sim = Sim::new(77, multi_fleet_catalog(), sim_policy(77));
        let w_small = sim
            .register_new_worker(
                0,
                Arc::new(InstanceId::try_new("i-esc-small").expect("id")),
                false,
                false,
                None,
            )
            .expect("small");
        let w_large = sim
            .register_new_worker(
                2,
                Arc::new(InstanceId::try_new("i-esc-large").expect("id")),
                false,
                false,
                None,
            )
            .expect("large");

        let target = Some(TargetLabel::try_new("//heavy:link").expect("target"));
        let mnemonic = Some(Mnemonic::try_new("Link").expect("mnemonic"));
        let op = sim
            .execute_request(simple_request(
                "operations/esc-mem",
                b"esc-mem",
                100,
                false,
                target.clone(),
                mnemonic.clone(),
            ))
            .expect("execute");
        let att2_id = exercise_disk_shortage_decline(&mut sim, w_small, w_large, op);

        // OOM kill with peak 18 GiB escalates reservation and records kill floor in ResourceSketch.
        sim.deliver_worker_event(
            w_large,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: att2_id.clone(),
                usage: AttemptUsage {
                    window_quantile_cpu_millicores: None,
                    peak_memory: Some(Bytes::gib(18)),
                    peak_disk: Some(Bytes::gib(2)),
                    cpu_time: Some(Duration::from_secs(2)),
                    wall_time: Duration::from_secs(2),
                    oom_kills: 1,
                },
                kill: Some(KillCause::Oom),
                side_channel_memory_failure: false,
                deadline_exceeded: false,
            }),
            "oom_escalate",
            true,
        );
        assert_eq!(
            sim.scheduler
                .operations()
                .get(op)
                .expect("op")
                .retry_counts
                .memory_steps,
            1
        );
        sim.deliver_worker_event(
            w_large,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id: att2_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            "old_att_completed",
            true,
        );

        let op2 = sim
            .execute_request(simple_request(
                "operations/esc-mem-next",
                b"esc-mem-next",
                100,
                false,
                target,
                mnemonic,
            ))
            .expect("execute op2");
        assert!(
            sim.scheduler
                .operations()
                .get(op2)
                .expect("op2")
                .reservation
                .memory
                >= Bytes::gib(18)
        );
        sim.run_to_quiescence();
    }

    #[test]
    fn configuration_rollout_uses_real_scheduler_replacement_cordon() {
        use gang_config::{FleetPolicy, HistoryWindow, InstanceBounds};
        use gang_reconciler::{
            Action, FleetPass, HostedSnapshot, Plan, Reconciler, SourceProfiles,
        };
        use gang_spi::{FleetInstance, InstanceGeneration};
        use gang_types::InstanceLifecycle;

        let mut sim = Sim::new(42, multi_fleet_catalog(), sim_policy(42));
        let name = sim.fleet_name(0);
        let old = Arc::new(InstanceId::try_new("i-old").expect("id"));
        sim.register_new_worker(0, Arc::clone(&old), false, false, None)
            .expect("old worker");
        let policy = FleetPolicy {
            name: name.clone(),
            isa: Isa::X86_64,
            action_environment: "host:sim".parse().expect("environment"),
            instances: InstanceBounds::try_new(1, NonZeroU32::MIN).expect("bounds"),
            vcpus_per_instance: NonZeroU32::new(4).expect("vcpus"),
            memory_per_instance: NonZeroBytes::gib(8),
            disk_per_instance: NonZeroBytes::gib(40),
            idle_timeout: Duration::from_mins(1),
            max_drain_wait: Duration::from_mins(1),
            boot_grace: Duration::from_secs(30),
            instance_types: [].into(),
            actions: FleetActionPolicy::default(),
        };
        let scaling = Arc::new(ScalingConfig::default());
        let profiles = SourceProfiles::new(&scaling, HistoryWindow::from_units(1));
        let mut reconciler = Reconciler::new(std::slice::from_ref(&policy), scaling, profiles);
        let mut fleets = [FleetPass::new(policy)];
        fleets[0].supply.desired = 1;
        fleets[0].supply.instances.push(FleetInstance {
            id: old.as_ref().clone(),
            lifecycle: InstanceLifecycle::InService,
            generation: InstanceGeneration::Stale,
            launched_at: sim.now().wall,
            release_first: false,
        });
        let mut hosted = HostedSnapshot::default();
        let mut plan = Plan::new();
        let mut snapshot = SchedulerSnapshot::default();
        reconcile_snapshot(
            &mut sim,
            &mut hosted,
            &mut snapshot,
            &mut reconciler,
            &mut fleets,
            &mut plan,
        );
        sim.advance_clock(60_000, false);
        reconcile_snapshot(
            &mut sim,
            &mut hosted,
            &mut snapshot,
            &mut reconciler,
            &mut fleets,
            &mut plan,
        );
        assert!(
            plan.steps
                .iter()
                .any(|step| matches!(step.action, Action::ScaleOut { to: 2, .. }))
        );
        assert!(!sim.scheduler.cordons().is_replacing(0, &old));
        fleets[0].supply.desired = 2;
        let new = Arc::new(InstanceId::try_new("i-new").expect("id"));
        sim.register_new_worker(0, Arc::clone(&new), false, false, None)
            .expect("new worker");
        fleets[0].supply.instances.push(FleetInstance {
            id: new.as_ref().clone(),
            lifecycle: InstanceLifecycle::InService,
            generation: InstanceGeneration::Current,
            launched_at: sim.now().wall,
            release_first: false,
        });
        reconcile_snapshot(
            &mut sim,
            &mut hosted,
            &mut snapshot,
            &mut reconciler,
            &mut fleets,
            &mut plan,
        );
        assert!(
            plan.steps.iter().any(
                |step| matches!(&step.action, Action::ReplaceInstance(id) if id == old.as_ref())
            )
        );
        sim.scheduler
            .replace_instance(sim.now(), &name, &old, &mut sim.effects)
            .expect("replace");
        assert!(sim.scheduler.cordons().is_replacing(0, &old));
        reconcile_snapshot(
            &mut sim,
            &mut hosted,
            &mut snapshot,
            &mut reconciler,
            &mut fleets,
            &mut plan,
        );
        assert!(plan.steps.iter().any(|step| matches!(&step.action, Action::Terminate { instance, mode: gang_spi::TerminationMode::Replace, .. } if instance == old.as_ref())));
    }

    fn reconcile_snapshot(
        sim: &mut Sim,
        hosted: &mut gang_reconciler::HostedSnapshot,
        snapshot: &mut SchedulerSnapshot,
        reconciler: &mut gang_reconciler::Reconciler,
        fleets: &mut [gang_reconciler::FleetPass],
        plan: &mut gang_reconciler::Plan,
    ) {
        sim.scheduler.snapshot(sim.now(), snapshot);
        hosted.replace(snapshot);
        let now = sim.now();
        reconciler.reconcile(
            fleets,
            hosted,
            gang_reconciler::PassTime {
                now: now.tick,
                wall: now.wall,
            },
            plan,
        );
    }

    #[test]
    fn adversarial_cordons_overlapping_generations_and_backward_wall_clock() {
        let mut sim = Sim::new(99, multi_fleet_catalog(), sim_policy(99));
        let inst = Arc::new(InstanceId::try_new("i-overlap").expect("id"));
        let fleet0 = sim.fleet_name(0);

        let gen1 = sim
            .register_new_worker(0, Arc::clone(&inst), false, false, None)
            .expect("gen1");
        let gen2 = sim
            .register_new_worker(0, Arc::clone(&inst), false, false, None)
            .expect("gen2");
        sim.scheduler
            .replace_instance(sim.now(), &fleet0, &inst, &mut sim.effects)
            .expect("replace");
        // A generation registering while the replacement cordon holds must join it.
        let gen3 = sim
            .register_new_worker(0, Arc::clone(&inst), false, false, None)
            .expect("gen3");
        for wk in [gen1, gen2, gen3] {
            let w = sim.scheduler.workers().get(wk).expect("worker");
            assert!(
                w.drain().is_cordoned()
                    && w.drain().is_draining()
                    && !w.is_available_for_dispatch()
            );
        }
        assert!(sim.scheduler.cordons().is_replacing(0, &inst));

        sim.effects.clear();
        sim.scheduler
            .set_draining(sim.now(), &fleet0, &inst, false, &mut sim.effects)
            .expect("set_draining");
        assert!(sim.scheduler.cordons().is_replacing(0, &inst));
        sim.check_invariants("replacement_survives_uncordon");

        let empty_census = Census::new(Vec::new());
        let present_census = Census::new(vec![(fleet0, Arc::clone(&inst))]);
        let grace = Duration::from_secs(10);

        sim.scheduler.retain_drains(
            sim.now(),
            sim.now().tick,
            grace,
            &empty_census,
            &mut sim.effects,
        );
        assert!(sim.scheduler.cordons().contains(0, &inst));
        sim.advance_clock(5_000, false);
        sim.scheduler.retain_drains(
            sim.now(),
            sim.now().tick,
            grace,
            &present_census,
            &mut sim.effects,
        );
        assert_eq!(sim.scheduler.cordons().absent_since(0, &inst), None);

        // Jump wall clock backward by 2 hours while monotonic tick advances.
        sim.wall_ms = sim.wall_ms.saturating_sub(2 * 3_600 * 1_000);
        sim.advance_clock(1_000, false);
        sim.scheduler.retain_drains(
            sim.now(),
            sim.now().tick,
            grace,
            &empty_census,
            &mut sim.effects,
        );
        assert!(sim.scheduler.cordons().contains(0, &inst));
        sim.advance_clock(11_000, false);
        sim.scheduler.retain_drains(
            sim.now(),
            sim.now().tick,
            grace,
            &empty_census,
            &mut sim.effects,
        );
        assert!(!sim.scheduler.cordons().contains(0, &inst));
        sim.check_invariants("after_backward_wall_and_cordon_prune");

        let healthy = sim
            .register_new_worker(
                0,
                Arc::new(InstanceId::try_new("i-healthy").expect("id")),
                false,
                false,
                None,
            )
            .expect("healthy");
        assert!(
            sim.scheduler
                .workers()
                .get(healthy)
                .expect("h")
                .is_available_for_dispatch()
        );
        for _ in 0..80 {
            sim.wall_ms = sim.wall_ms.saturating_sub(5_000).max(120_000);
            sim.step_random();
        }
        sim.run_to_quiescence();
    }

    #[test]
    fn regression_redundant_unwatch_does_not_delay_client_less_expiry() {
        let mut sim = Sim::new(314, multi_fleet_catalog(), sim_policy(314));
        let mut req = simple_request(
            "operations/unwatch-reg",
            b"unwatch-reg",
            100,
            false,
            None,
            None,
        );
        req.initial_watchers = 0;

        let op = sim.execute_request(req).expect("admit zero-watcher op");
        let original_deadline = sim
            .scheduler
            .next_deadline()
            .expect("client-less timer armed");

        // Halfway through client_action_timeout, a redundant unwatch must NOT push the deadline back.
        sim.advance_clock(6_000, false);
        sim.effects.clear();
        sim.scheduler.unwatch(sim.now(), op, &mut sim.effects);
        assert_eq!(sim.scheduler.next_deadline(), Some(original_deadline));

        sim.advance_to_tick(original_deadline);
        sim.action_timer_sweep();
        assert!(
            sim.scheduler.operations().get(op).is_none(),
            "client-less queued op must expire at original deadline despite redundant unwatch"
        );
        assert_eq!(
            sim.terminal_events.get(&op),
            Some(&OperationUpdate::Cancelled(CancelCause::ClientLessExpiry)),
            "expired queued operation must release actor-owned state through a terminal event"
        );
    }

    fn record_term1_sample(
        sim: &mut Sim,
        worker: WorkerKey,
        target: TargetLabel,
        mnemonic: Mnemonic,
    ) {
        let op1 = sim
            .execute_request(simple_request(
                "operations/term1-a",
                b"term1-a",
                100,
                false,
                Some(target),
                Some(mnemonic),
            ))
            .expect("op1");
        let att1 = sim
            .scheduler
            .attempts()
            .active_for_operation(op1)
            .and_then(|ak| sim.scheduler.attempts().get(ak))
            .expect("att1")
            .id
            .clone();
        let start_wall = sim.now().wall;
        sim.advance_clock(3_500, false);
        let end_wall = sim.now().wall;

        sim.deliver_worker_event(
            worker,
            WorkerEvent::Accept {
                attempt_id: att1.clone(),
            },
            "term1_accept",
            true,
        );
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Executed(WorkerExecuted {
                attempt_id: att1.clone(),
                usage: AttemptUsage {
                    window_quantile_cpu_millicores: None,
                    peak_memory: Some(Bytes::gib(10)),
                    peak_disk: Some(Bytes::gib(12)),
                    cpu_time: Some(Duration::from_secs(14)),
                    wall_time: Duration::from_millis(3_500),
                    oom_kills: 0,
                },
                kill: None,
                side_channel_memory_failure: false,
                deadline_exceeded: false,
            }),
            "term1_executed",
            true,
        );
        sim.deliver_worker_event(
            worker,
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id: att1,
                status: CompletionStatus::Ok,
                execution_timestamps: Some((start_wall, end_wall)),
            }),
            "term1_completed",
            true,
        );
    }

    #[test]
    fn term_boundary_learned_preservation_across_scheduler_terms() {
        let catalog = multi_fleet_catalog();
        let policy = sim_policy(2026);
        let mut sim1 = Sim::new(2026, catalog.clone(), policy.clone());
        let w1 = sim1
            .register_new_worker(
                2,
                Arc::new(InstanceId::try_new("i-term1").expect("id")),
                false,
                false,
                None,
            )
            .expect("term1 worker");

        let target = TargetLabel::try_new("//core:compiler").expect("target");
        let mnemonic = Mnemonic::try_new("Rustc").expect("mnemonic");
        record_term1_sample(&mut sim1, w1, target.clone(), mnemonic.clone());

        let snapshot_wall = sim1.now().wall;
        let learned1 = sim1.scheduler.into_learned();
        let byte_limit = learned1.byte_limit().get();
        let mut records: Vec<LearnedHistory> = Vec::new();
        learned1.snapshot(snapshot_wall, &mut records);
        assert!(!records.is_empty());
        assert!(records.iter().all(|r| r.body.len() <= byte_limit));

        let mut learned2 =
            Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("fresh learned2");
        learned2
            .restore(snapshot_wall + Duration::from_secs(1), &records)
            .expect("restore v1 records");

        let key = SketchKey::for_attempt(Some(target.as_str()), Some(mnemonic.as_str()), "");
        let entry = learned2
            .histories_mut()
            .resource_mut()
            .lookup(&key, (snapshot_wall.as_unix_millis() / 1000) + 1)
            .expect("restored sketch entry");
        let shaped = learned2.histories().resource().shape(&entry);
        assert!(shaped.memory_kb >= 10 * 1024 * 1024);
        assert!(shaped.disk_kb >= 12 * 1024 * 1024);

        let mut sim2 = Sim::with_learned(2027, catalog, policy, learned2);
        sim2.wall_ms = snapshot_wall.as_unix_millis() + 2_000;
        sim2.register_new_worker(
            2,
            Arc::new(InstanceId::try_new("i-term2").expect("id")),
            false,
            false,
            None,
        )
        .expect("term2 worker");

        let op2 = sim2
            .execute_request(simple_request(
                "operations/term2-a",
                b"term2-a",
                100,
                false,
                Some(target),
                Some(mnemonic),
            ))
            .expect("term2 execute");
        let rec = sim2.scheduler.operations().get(op2).expect("op2");
        assert!(rec.reservation.memory >= Bytes::gib(10));
        assert!(rec.reservation.disk >= Bytes::gib(12));

        let mut snap = SchedulerSnapshot::default();
        sim2.scheduler.snapshot(sim2.now(), &mut snap);
        assert_eq!(snap.executing.len(), 1);
        assert_eq!(
            snap.executing[0].expected,
            Some(Duration::from_millis(3_500))
        );

        for _ in 0..100 {
            sim2.step_random();
        }
        sim2.run_to_quiescence();
    }
}
