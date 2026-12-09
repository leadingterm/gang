//! Per-event incremental invariant checker and changed-set completeness oracle for [`Sim`].
//!
//! Each event's changed set [`Dirty`] is the closure of its subjects under the scheduler's own
//! dependency relations, seeded by everything the scheduler reports about the event (effects,
//! worker/hold/capacity/rootfs/scan-epoch diffs). Checking every state invariant over [`Dirty`]
//! plus O(1) aggregate pigeonhole counts (`ops.len()`, `ops.dedup_len()`, `queue.len()`,
//! `queue.fleet_len(f)`, `attempts.len()`, and the 18 pending cells) is complete for every
//! single-event transition while keeping per-event cost proportional to `|Dirty|`.
//!
//! Pure read-API projections (`snapshot()` and `actions()`) have no derived indices of their
//! own and are verified by property tests over trajectory-drawn states and scenario checkpoints
//! ([`Sim::check_full`]), rather than re-run on every event.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use gang_clock::Tick;
use gang_scheduler::{
    AttemptKey, AttemptPhase, BackfillLease, DrainSources, Effect, FleetCapacity, OldestQueued,
    OperationKey, OperationStage, OperationUpdate, PriorityTier, QueueKey, RetryCounts, Scheduler,
    Servable, WorkerEvent, WorkerKey, candidate_fleets, weight_for_reservation,
};
use gang_types::{
    ActionEnvironment, ActionResources, AttemptId, CpuWeight, FleetSet, InstanceId, property,
};

use super::Sim;

const TIER_COUNT: usize = PriorityTier::DISPATCH_ORDER.len();
const PENDING_REASON_COUNT: usize = 6;

fn pending_reason_index(reason: &str) -> usize {
    match reason {
        "no_fitting_worker" => 0,
        "disk" => 1,
        "cpu_saturation" => 2,
        "no_tier_credit" => 3,
        "held_by" => 4,
        "beyond_scan_limit" => 5,
        other => panic!("unknown pending reason label: {other}"),
    }
}

/// Entities touched by the events since the last invariant check.
#[derive(Debug, Default)]
pub(crate) struct Dirty {
    /// Operations whose lifecycle, queue membership, candidates, or reservation may have changed.
    pub(crate) ops: HashSet<OperationKey>,
    /// Operations whose `pending_reason` alone may have changed (from placement scan epochs or
    /// `Effect::PendingReason`), avoiding redundant operation/queue/capacity checks.
    pub(crate) pending_ops: HashSet<OperationKey>,
    pub(crate) attempts: HashSet<AttemptKey>,
    pub(crate) workers: HashSet<WorkerKey>,
    pub(crate) fleets: FleetSet,
    pub(crate) capacity_fleets: FleetSet,
}

impl Dirty {
    fn clear(&mut self) {
        self.ops.clear();
        self.pending_ops.clear();
        self.attempts.clear();
        self.workers.clear();
        self.fleets = FleetSet::EMPTY;
        self.capacity_fleets = FleetSet::EMPTY;
    }
}

#[derive(Debug, Clone, Copy)]
struct TrackedOp {
    stage: OperationStage,
    skip_cache_lookup: bool,
    candidates: FleetSet,
    queue_key: QueueKey,
    pending: Option<(usize, usize, Tick)>,
    scan_fleet: Option<usize>,
}

#[derive(Debug, Clone)]
struct TrackedAttempt {
    worker: WorkerKey,
    operation: OperationKey,
    id: AttemptId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WorkerFingerprint {
    fleet: usize,
    instance: Arc<InstanceId>,
    capacity: ActionResources,
    reserved: ActionResources,
    inflight_attempts: u32,
    gate_running: u32,
    drain: DrainSources,
    disk_hold: bool,
    single_use_exhausted: bool,
    environment: Option<ActionEnvironment>,
}

/// Full entity projection used by `tests/checker.rs` to prove that every entity whose
/// invariant-relevant state changed during an event was included in [`Dirty`].
#[derive(Debug, Clone, PartialEq, Eq)]
struct OpProjection {
    stage: OperationStage,
    priority: i32,
    seq: u64,
    cpu_weight: CpuWeight,
    candidates: FleetSet,
    reservation: ActionResources,
    retry_counts: RetryCounts,
    pending_reason: Option<&'static str>,
    active_attempt: Option<AttemptKey>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AttemptProjection {
    phase: AttemptPhase,
    worker: WorkerKey,
    operation: OperationKey,
    reservation: ActionResources,
    owns_operation: bool,
    backfill_lease: Option<BackfillLease>,
    backfill_cleanup_deadline: Option<Tick>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WorkerProjection {
    fleet: usize,
    capacity: ActionResources,
    reserved: ActionResources,
    inflight_attempts: u32,
    gate_running: u32,
    drain: DrainSources,
    disk_hold: bool,
    single_use_exhausted: bool,
    environment: Option<ActionEnvironment>,
    is_replacing: bool,
}

#[derive(Debug, Clone)]
struct OracleProjection {
    ops: HashMap<OperationKey, OpProjection>,
    attempts: HashMap<AttemptKey, AttemptProjection>,
    workers: HashMap<WorkerKey, WorkerProjection>,
    fleet_holds: Vec<Vec<(QueueKey, WorkerKey, Option<Tick>)>>,
}

impl OracleProjection {
    fn capture(scheduler: &Scheduler, fleet_count: usize) -> Self {
        let ops_store = scheduler.operations();
        let attempts_store = scheduler.attempts();
        let workers_store = scheduler.workers();
        let queue = scheduler.queue();
        let cordons = scheduler.cordons();

        let ops = ops_store
            .iter()
            .map(|(key, op)| {
                (
                    key,
                    OpProjection {
                        stage: op.stage,
                        priority: op.priority,
                        seq: op.seq,
                        cpu_weight: op.cpu_weight,
                        candidates: op.candidates,
                        reservation: op.reservation,
                        retry_counts: op.retry_counts,
                        pending_reason: queue.pending_reason(op),
                        active_attempt: attempts_store.active_for_operation(key),
                    },
                )
            })
            .collect();

        let attempts = attempts_store
            .iter()
            .map(|(key, att)| {
                (
                    key,
                    AttemptProjection {
                        phase: att.phase,
                        worker: att.worker,
                        operation: att.operation,
                        reservation: att.reservation,
                        owns_operation: att.owns_operation(),
                        backfill_lease: att.backfill_lease(),
                        backfill_cleanup_deadline: att.backfill_cleanup_deadline(),
                    },
                )
            })
            .collect();

        let workers = workers_store
            .workers_sorted()
            .map(|(key, w)| {
                (
                    key,
                    WorkerProjection {
                        fleet: w.fleet,
                        capacity: w.ledger.capacity(),
                        reserved: w.ledger.reserved(),
                        inflight_attempts: w.inflight_attempts,
                        gate_running: w.gate_running,
                        drain: w.drain(),
                        disk_hold: w.has_disk_hold(),
                        single_use_exhausted: w.is_single_use_exhausted(),
                        environment: w.environment().cloned(),
                        is_replacing: cordons.is_replacing(w.fleet, &w.instance),
                    },
                )
            })
            .collect();

        let fleet_holds = (0..fleet_count)
            .map(|fleet| {
                queue
                    .headrooms(fleet)
                    .map(|(head, worker)| (head, worker, queue.backfill_lease_bound(fleet, head)))
                    .collect()
            })
            .collect();

        Self {
            ops,
            attempts,
            workers,
            fleet_holds,
        }
    }

    fn assert_covered(&self, after: &Self, dirty: &Dirty, seed: u64, step: usize, context: &str) {
        for (&op, before_proj) in &self.ops {
            let Some(after_proj) = after.ops.get(&op) else {
                assert!(
                    dirty.ops.contains(&op),
                    "seed={seed} step={step} ({context}): removed op {op:?} missing from Dirty::ops \
                     (before={before_proj:?})"
                );
                continue;
            };
            if after_proj == before_proj {
                continue;
            }
            let core_changed = before_proj.stage != after_proj.stage
                || before_proj.priority != after_proj.priority
                || before_proj.seq != after_proj.seq
                || before_proj.cpu_weight != after_proj.cpu_weight
                || before_proj.candidates != after_proj.candidates
                || before_proj.reservation != after_proj.reservation
                || before_proj.retry_counts != after_proj.retry_counts
                || before_proj.active_attempt != after_proj.active_attempt;
            if core_changed {
                assert!(
                    dirty.ops.contains(&op),
                    "seed={seed} step={step} ({context}): changed op {op:?} missing from Dirty::ops \
                     (before={before_proj:?}, after={after_proj:?})"
                );
            } else {
                assert!(
                    dirty.ops.contains(&op) || dirty.pending_ops.contains(&op),
                    "seed={seed} step={step} ({context}): pending-changed op {op:?} missing from Dirty \
                     (before={before_proj:?}, after={after_proj:?})"
                );
            }
        }
        for (&op, after_proj) in &after.ops {
            if !self.ops.contains_key(&op) {
                assert!(
                    dirty.ops.contains(&op),
                    "seed={seed} step={step} ({context}): new op {op:?} missing from Dirty::ops (after={after_proj:?})"
                );
            }
        }

        for (&att, before_proj) in &self.attempts {
            if after.attempts.get(&att) != Some(before_proj) {
                assert!(
                    dirty.attempts.contains(&att),
                    "seed={seed} step={step} ({context}): changed/removed attempt {att:?} missing from Dirty::attempts \
                     (before={before_proj:?}, after={:?})",
                    after.attempts.get(&att)
                );
            }
        }
        for (&att, after_proj) in &after.attempts {
            if !self.attempts.contains_key(&att) {
                assert!(
                    dirty.attempts.contains(&att),
                    "seed={seed} step={step} ({context}): new attempt {att:?} missing from Dirty::attempts (after={after_proj:?})"
                );
            }
        }

        for (&w, before_proj) in &self.workers {
            if after.workers.get(&w) != Some(before_proj) {
                assert!(
                    dirty.workers.contains(&w),
                    "seed={seed} step={step} ({context}): changed/removed worker {w:?} missing from Dirty::workers \
                     (before={before_proj:?}, after={:?})",
                    after.workers.get(&w)
                );
            }
        }
        for (&w, after_proj) in &after.workers {
            if !self.workers.contains_key(&w) {
                assert!(
                    dirty.workers.contains(&w),
                    "seed={seed} step={step} ({context}): new worker {w:?} missing from Dirty::workers (after={after_proj:?})"
                );
            }
        }

        for (fleet, (before_holds, after_holds)) in
            self.fleet_holds.iter().zip(&after.fleet_holds).enumerate()
        {
            if before_holds != after_holds {
                assert!(
                    dirty.fleets.contains(fleet),
                    "seed={seed} step={step} ({context}): fleet {fleet} holds changed without Dirty::fleets \
                     (before={before_holds:?}, after={after_holds:?})"
                );
            }
        }
    }
}

/// Reusable incremental shadow state owned by [`Sim`].
pub(crate) struct Incremental {
    pub(crate) dirty: Dirty,
    ops: HashMap<OperationKey, TrackedOp>,
    expected_live_ops: usize,
    expected_queued: usize,
    expected_fleet_queued: Vec<usize>,
    expected_dedup: usize,
    pending_members: [[BTreeSet<(Tick, OperationKey)>; PENDING_REASON_COUNT]; TIER_COUNT],
    scan_epochs: Vec<u64>,
    stamped_by_fleet: Vec<Vec<OperationKey>>,
    attempts: HashMap<AttemptKey, TrackedAttempt>,
    worker_attempts: HashMap<WorkerKey, HashSet<AttemptKey>>,
    cleanup_deadlines: HashSet<AttemptKey>,
    workers: HashMap<WorkerKey, WorkerFingerprint>,
    fleet_holds: Vec<Vec<(QueueKey, WorkerKey, Option<Tick>)>>,
    head_workers: HashMap<OperationKey, WorkerKey>,
    fleet_capacity: Vec<(Option<FleetCapacity>, bool)>,
    env_serving: BTreeMap<ActionEnvironment, FleetSet>,
    replacing: HashSet<(usize, Arc<InstanceId>)>,
    has_inflight_ratchet: bool,
    // Reusable scratch buffers to keep steady-state checks allocation-free.
    scratch_ops: Vec<OperationKey>,
    scratch_attempts: Vec<AttemptKey>,
    scratch_workers: Vec<WorkerKey>,
    scratch_pinned: Vec<WorkerKey>,
    scratch_holds: Vec<(QueueKey, WorkerKey, Option<Tick>)>,
    scratch_envs: Vec<ActionEnvironment>,
    oracle: Option<OracleProjection>,
}

impl Incremental {
    pub(crate) fn new(scheduler: &Scheduler, fleet_count: usize) -> Self {
        let capacity = scheduler.capacity();
        let observed = capacity.memory_observed();
        let fleet_capacity = (0..fleet_count)
            .map(|fleet| (capacity.fleet(fleet), observed.contains(fleet)))
            .collect();
        let all_fleets = all_fleets_set(fleet_count);
        let mut env_serving = BTreeMap::new();
        for env_str in Servable::new(scheduler.workers()).offered(all_fleets) {
            if let Ok(env) = env_str.parse::<ActionEnvironment>() {
                let serving = Servable::new(scheduler.workers()).fleets_serving(&env, all_fleets);
                env_serving.insert(env, serving);
            }
        }
        Self {
            dirty: Dirty::default(),
            ops: HashMap::with_capacity(64),
            expected_live_ops: 0,
            expected_queued: 0,
            expected_fleet_queued: vec![0; fleet_count],
            expected_dedup: 0,
            pending_members: std::array::from_fn(|_| std::array::from_fn(|_| BTreeSet::new())),
            scan_epochs: vec![0; fleet_count],
            stamped_by_fleet: (0..fleet_count).map(|_| Vec::with_capacity(128)).collect(),
            attempts: HashMap::with_capacity(64),
            worker_attempts: HashMap::with_capacity(16),
            cleanup_deadlines: HashSet::new(),
            workers: HashMap::with_capacity(16),
            fleet_holds: (0..fleet_count).map(|_| Vec::with_capacity(16)).collect(),
            head_workers: HashMap::with_capacity(16),
            fleet_capacity,
            env_serving,
            replacing: HashSet::new(),
            has_inflight_ratchet: false,
            scratch_ops: Vec::with_capacity(64),
            scratch_attempts: Vec::with_capacity(64),
            scratch_workers: Vec::with_capacity(16),
            scratch_pinned: Vec::with_capacity(16),
            scratch_holds: Vec::with_capacity(16),
            scratch_envs: Vec::with_capacity(4),
            oracle: None,
        }
    }

    pub(crate) fn enable_oracle(&mut self, scheduler: &Scheduler, fleet_count: usize) {
        self.oracle = Some(OracleProjection::capture(scheduler, fleet_count));
    }
}

fn all_fleets_set(fleet_count: usize) -> FleetSet {
    let mut set = FleetSet::EMPTY;
    for fleet in 0..fleet_count {
        set.insert(fleet);
    }
    set
}

impl Sim {
    /// Enables the full-state and changed-set completeness oracle on every subsequent check.
    pub(crate) fn enable_oracle(&mut self) {
        let fleets = self.catalog.len();
        self.inc.enable_oracle(&self.scheduler, fleets);
    }

    /// Seeds an operation and its active attempt before an event that targets it.
    pub(crate) fn seed_op_before(&mut self, op: OperationKey) {
        self.inc.dirty.ops.insert(op);
        if let Some(att) = self.scheduler.attempts().active_for_operation(op) {
            self.inc.dirty.attempts.insert(att);
        }
    }

    /// Seeds a worker and any attempt/operation (plus history siblings when resource history or
    /// live usage can change) before delivering `event` to `worker`.
    pub(crate) fn seed_worker_event_before(&mut self, worker: WorkerKey, event: &WorkerEvent) {
        self.inc.dirty.workers.insert(worker);
        match event {
            WorkerEvent::Accept { attempt_id } | WorkerEvent::Decline { attempt_id, .. } => {
                self.seed_attempt_id_before(attempt_id, false);
            }
            WorkerEvent::Executed(executed) => {
                let refits_siblings =
                    !executed.usage.wall_time.is_zero() || self.inc.has_inflight_ratchet;
                self.seed_attempt_id_before(&executed.attempt_id, refits_siblings);
            }
            WorkerEvent::Completed(completed) => {
                self.seed_attempt_id_before(&completed.attempt_id, false);
            }
            WorkerEvent::KeepAlive { inflight, .. } => {
                if !inflight.is_empty() {
                    self.inc.has_inflight_ratchet = true;
                    for update in inflight {
                        self.seed_attempt_id_before(&update.attempt_id, true);
                    }
                }
            }
            WorkerEvent::EffectiveSlots(_) | WorkerEvent::GoingAway => {}
        }
    }

    fn seed_attempt_id_before(&mut self, attempt_id: &AttemptId, include_siblings: bool) {
        let Some(att_key) = self.scheduler.attempts().lookup_id(attempt_id) else {
            return;
        };
        self.inc.dirty.attempts.insert(att_key);
        let Some(att) = self.scheduler.attempts().get(att_key) else {
            return;
        };
        let op = att.operation;
        self.inc.dirty.ops.insert(op);
        if include_siblings {
            self.inc
                .dirty
                .ops
                .extend(self.scheduler.history_siblings(op));
        }
    }

    /// Seeds a worker, its attempts, their operations, and their history siblings before
    /// disconnecting `worker` (whose terminal operations lose their profile during disconnect).
    pub(crate) fn seed_worker_lost_before(&mut self, worker: WorkerKey) {
        self.inc.dirty.workers.insert(worker);
        self.inc.scratch_attempts.clear();
        self.inc
            .scratch_attempts
            .extend_from_slice(self.scheduler.attempts().worker_attempts(worker));
        for index in 0..self.inc.scratch_attempts.len() {
            let att_key = self.inc.scratch_attempts[index];
            self.inc.dirty.attempts.insert(att_key);
            if let Some(att) = self.scheduler.attempts().get(att_key) {
                let op = att.operation;
                self.inc.dirty.ops.insert(op);
                self.inc
                    .dirty
                    .ops
                    .extend(self.scheduler.history_siblings(op));
            }
        }
    }

    /// Seeds workers and attempts whose timer deadlines are due at `now` before `on_timer` runs,
    /// capturing history siblings before any timed-out worker or fenced backfill drops profiles.
    pub(crate) fn seed_timer_before(&mut self, now: Tick) {
        let timeout = self.scheduler.policy().worker_timeout;
        self.inc.scratch_workers.clear();
        for (w_key, worker) in self.scheduler.workers().workers_sorted() {
            if worker.last_seen.tick + timeout <= now {
                self.inc.scratch_workers.push(w_key);
            }
        }
        for &att_key in &self.inc.cleanup_deadlines {
            self.inc.dirty.attempts.insert(att_key);
            if let Some(att) = self.scheduler.attempts().get(att_key)
                && att
                    .backfill_cleanup_deadline()
                    .is_some_and(|deadline| deadline <= now)
            {
                self.inc.scratch_workers.push(att.worker);
            }
        }
        let workers: Vec<WorkerKey> = std::mem::take(&mut self.inc.scratch_workers);
        for &w_key in &workers {
            self.seed_worker_lost_before(w_key);
        }
        self.inc.scratch_workers = workers;
    }

    /// Seeds [`Dirty`] from every key carried in `self.effects`. Called from `verify_effects`
    /// (accumulating across batched steps such as `run_to_quiescence`) and again inside
    /// `check_invariants` for tests that invoke the scheduler directly.
    pub(crate) fn seed_from_effects(&mut self) {
        let dirty = &mut self.inc.dirty;
        for effect in &self.effects {
            match effect {
                Effect::AssignWorker {
                    worker,
                    attempt,
                    operation,
                    ..
                } => {
                    dirty.workers.insert(*worker);
                    dirty.attempts.insert(*attempt);
                    dirty.ops.insert(*operation);
                }
                Effect::KillWorker {
                    worker, attempt, ..
                } => {
                    dirty.workers.insert(*worker);
                    dirty.attempts.insert(*attempt);
                }
                Effect::SetWorkerDraining { worker, .. }
                | Effect::RehomeWorker { worker, .. }
                | Effect::CloseWorker { worker }
                | Effect::BackfillFenceRefused { worker, .. } => {
                    dirty.workers.insert(*worker);
                }
                Effect::NotifyWatchers { operation, event } => {
                    dirty.ops.insert(*operation);
                    if let OperationUpdate::Executing { worker, .. } = event {
                        dirty.workers.insert(*worker);
                    }
                }
                Effect::QueueWaitEnded {
                    operation, fleet, ..
                } => {
                    dirty.ops.insert(*operation);
                    if let Some(fleet) = *fleet {
                        dirty.fleets.insert(fleet);
                    }
                }
                Effect::ClientLessArmed { operation, .. }
                | Effect::Requeued { operation, .. }
                | Effect::RecordAttempt { operation, .. } => {
                    dirty.ops.insert(*operation);
                }
                Effect::PendingReason { operation, .. } => {
                    dirty.pending_ops.insert(*operation);
                }
                Effect::RecordObservation(obs) => {
                    dirty.ops.insert(obs.operation);
                    dirty.workers.insert(obs.worker);
                }
                Effect::AuditGateTier(_)
                | Effect::BackfillPreemptions { .. }
                | Effect::BackfillWastedCpu(_)
                | Effect::BackfillHeadStarted { .. } => {}
            }
        }
    }

    /// Runs the per-event incremental invariant checker across every entity in [`Dirty`] plus
    /// O(1) aggregate counts, and when enabled checks changed-set completeness and full-oracle
    /// agreement.
    pub(crate) fn check_invariants(&mut self, context: &str) {
        self.seed_after_event(context);
        self.close_dirty_relations();

        self.check_distinct_pins_incremental(context);
        self.check_worker_ledgers_incremental(context);
        self.check_attempt_indices_incremental(context);
        self.check_operations_and_queue_incremental(context);
        self.check_replacement_cordons_incremental(context);
        self.check_capacity_incremental(context);
        self.check_pending_cells_incremental(context);
        self.check_liveness(context);

        self.sync_worker_and_hold_shadows();

        if let Some(before) = self.inc.oracle.take() {
            let after = OracleProjection::capture(&self.scheduler, self.catalog.len());
            before.assert_covered(&after, &self.inc.dirty, self.seed, self.step, context);
            self.check_full(context);
            self.inc.oracle = Some(after);
        }

        self.inc.dirty.clear();
    }

    fn seed_after_event(&mut self, context: &str) {
        self.seed_from_effects();
        if context == "on_timer" {
            for &att in &self.inc.cleanup_deadlines {
                self.inc.dirty.attempts.insert(att);
            }
        }
        self.seed_worker_and_rootfs_diffs();
        self.seed_fleet_hold_capacity_and_scan_diffs();
    }

    fn seed_worker_and_rootfs_diffs(&mut self) {
        let fleet_count = self.catalog.len();
        let workers = self.scheduler.workers();
        let cordons = self.scheduler.cordons();
        let ops = self.scheduler.operations();

        self.inc.scratch_envs.clear();
        for (w_key, worker) in workers.workers_sorted() {
            let replacing = cordons.is_replacing(worker.fleet, &worker.instance);
            let replacing_changed = replacing
                != self
                    .inc
                    .replacing
                    .contains(&(worker.fleet, Arc::clone(&worker.instance)));
            match self.inc.workers.get(&w_key) {
                None => {
                    self.inc.dirty.workers.insert(w_key);
                    self.inc.dirty.fleets.insert(worker.fleet);
                    if let Some(env) = worker.environment() {
                        self.inc.scratch_envs.push(env.clone());
                    }
                }
                Some(prev) => {
                    let changed = replacing_changed
                        || prev.fleet != worker.fleet
                        || prev.capacity != worker.ledger.capacity()
                        || prev.reserved != worker.ledger.reserved()
                        || prev.inflight_attempts != worker.inflight_attempts
                        || prev.gate_running != worker.gate_running
                        || prev.drain != worker.drain()
                        || prev.disk_hold != worker.has_disk_hold()
                        || prev.single_use_exhausted != worker.is_single_use_exhausted()
                        || prev.environment.as_ref() != worker.environment()
                        || prev.instance != worker.instance;
                    if changed {
                        self.inc.dirty.workers.insert(w_key);
                        self.inc.dirty.fleets.insert(worker.fleet);
                        if prev.fleet != worker.fleet {
                            self.inc.dirty.fleets.insert(prev.fleet);
                        }
                        if prev.environment.as_ref() != worker.environment()
                            || prev.drain.is_retiring() != worker.drain().is_retiring()
                        {
                            if let Some(env) = &prev.environment {
                                self.inc.scratch_envs.push(env.clone());
                            }
                            if let Some(env) = worker.environment() {
                                self.inc.scratch_envs.push(env.clone());
                            }
                        }
                    }
                }
            }
        }
        for (&w_key, prev) in &self.inc.workers {
            if workers.get(w_key).is_none() {
                self.inc.dirty.workers.insert(w_key);
                self.inc.dirty.fleets.insert(prev.fleet);
                if let Some(env) = &prev.environment {
                    self.inc.scratch_envs.push(env.clone());
                }
            }
        }

        if !self.inc.scratch_envs.is_empty() {
            let all_fleets = all_fleets_set(fleet_count);
            let servable = Servable::new(workers);
            for index in 0..self.inc.scratch_envs.len() {
                let env = self.inc.scratch_envs[index].clone();
                let now_serving = servable.fleets_serving(&env, all_fleets);
                if self.inc.env_serving.get(&env).copied() != Some(now_serving) {
                    self.inc.env_serving.insert(env.clone(), now_serving);
                    self.inc.dirty.ops.extend(ops.queued_pinned(&env));
                }
            }
        }
    }

    fn seed_fleet_hold_capacity_and_scan_diffs(&mut self) {
        let fleet_count = self.catalog.len();
        let queue = self.scheduler.queue();
        let ops = self.scheduler.operations();
        let capacity = self.scheduler.capacity();

        for fleet in 0..fleet_count {
            self.inc.scratch_holds.clear();
            self.inc.scratch_holds.extend(
                queue
                    .headrooms(fleet)
                    .map(|(head, worker)| (head, worker, queue.backfill_lease_bound(fleet, head))),
            );
            if self.inc.scratch_holds != self.inc.fleet_holds[fleet] {
                self.inc.dirty.fleets.insert(fleet);
                for &(head, worker, _) in &self.inc.fleet_holds[fleet] {
                    self.inc.dirty.ops.insert(head.key);
                    self.inc.dirty.workers.insert(worker);
                }
                for &(head, worker, _) in &self.inc.scratch_holds {
                    self.inc.dirty.ops.insert(head.key);
                    self.inc.dirty.workers.insert(worker);
                }
            }
        }

        let observed = capacity.memory_observed();
        for fleet in 0..fleet_count {
            let now_cap = (capacity.fleet(fleet), observed.contains(fleet));
            if self.inc.fleet_capacity[fleet] != now_cap {
                self.inc.fleet_capacity[fleet] = now_cap;
                self.inc.dirty.capacity_fleets.insert(fleet);
                self.inc.dirty.fleets.insert(fleet);
                self.inc
                    .dirty
                    .ops
                    .extend(self.scheduler.matching_operations(fleet));
            }
        }

        let scan_limit = self.scheduler.policy().dispatch_scan_limit;
        for fleet in 0..fleet_count {
            let now_epoch = queue.scan_epoch(fleet);
            if now_epoch != self.inc.scan_epochs[fleet] {
                self.inc.dirty.fleets.insert(fleet);
                for op in self.inc.stamped_by_fleet[fleet].drain(..) {
                    if let Some(tracked) = self.inc.ops.get_mut(&op)
                        && tracked.scan_fleet == Some(fleet)
                    {
                        tracked.scan_fleet = None;
                    }
                    self.inc.dirty.pending_ops.insert(op);
                }
                for entry in queue.scan_window(fleet, scan_limit) {
                    if ops
                        .get(entry.key)
                        .is_some_and(|op| queue.pending_scan_fleet(op) == Some(fleet))
                    {
                        self.inc.dirty.pending_ops.insert(entry.key);
                    }
                }
                self.inc.scan_epochs[fleet] = now_epoch;
            }
        }
    }

    fn close_dirty_relations(&mut self) {
        let workers = self.scheduler.workers();
        let attempts = self.scheduler.attempts();
        let ops = self.scheduler.operations();
        let queue = self.scheduler.queue();

        loop {
            let before = (
                self.inc.dirty.ops.len(),
                self.inc.dirty.attempts.len(),
                self.inc.dirty.workers.len(),
            );

            self.inc.scratch_workers.clear();
            self.inc
                .scratch_workers
                .extend(self.inc.dirty.workers.iter().copied());
            for &w_key in &self.inc.scratch_workers {
                if let Some(worker) = workers.get(w_key) {
                    self.inc.dirty.fleets.insert(worker.fleet);
                    if let Some(head) = queue.holder_of(worker.fleet, w_key) {
                        self.inc.dirty.ops.insert(head.key);
                    }
                }
                if let Some(prev) = self.inc.workers.get(&w_key) {
                    self.inc.dirty.fleets.insert(prev.fleet);
                }
                for &att in attempts.worker_attempts(w_key) {
                    self.inc.dirty.attempts.insert(att);
                }
                if let Some(prev_atts) = self.inc.worker_attempts.get(&w_key) {
                    for &att in prev_atts {
                        self.inc.dirty.attempts.insert(att);
                    }
                }
            }

            self.inc.scratch_attempts.clear();
            self.inc
                .scratch_attempts
                .extend(self.inc.dirty.attempts.iter().copied());
            for &att_key in &self.inc.scratch_attempts {
                if let Some(att) = attempts.get(att_key) {
                    self.inc.dirty.workers.insert(att.worker);
                    self.inc.dirty.ops.insert(att.operation);
                    if let Some(lease) = att.backfill_lease() {
                        self.inc.dirty.ops.insert(lease.holder);
                    }
                }
                if let Some(prev) = self.inc.attempts.get(&att_key) {
                    self.inc.dirty.workers.insert(prev.worker);
                    self.inc.dirty.ops.insert(prev.operation);
                }
            }

            self.inc.scratch_ops.clear();
            self.inc
                .scratch_ops
                .extend(self.inc.dirty.ops.iter().copied());
            for &op_key in &self.inc.scratch_ops {
                if let Some(att_key) = attempts.active_for_operation(op_key) {
                    self.inc.dirty.attempts.insert(att_key);
                }
                if let Some(&held_worker) = self.inc.head_workers.get(&op_key) {
                    self.inc.dirty.workers.insert(held_worker);
                }
                if let Some(op) = ops.get(op_key)
                    && let Some(holder) = queue.pending_holder(op)
                {
                    self.inc.dirty.ops.insert(holder);
                }
            }

            let after = (
                self.inc.dirty.ops.len(),
                self.inc.dirty.attempts.len(),
                self.inc.dirty.workers.len(),
            );
            if after == before {
                break;
            }
        }
    }

    fn check_distinct_pins_incremental(&mut self, context: &str) {
        let queue = self.scheduler.queue();
        let workers = self.scheduler.workers();
        for fleet in self.inc.dirty.fleets {
            for (head, worker) in queue.headrooms(fleet) {
                assert_eq!(
                    queue.holder_of(fleet, worker),
                    Some(head),
                    "seed={} step={} ({context}): the worker index misses {head:?} on {worker:?}",
                    self.seed,
                    self.step
                );
            }
            for &worker in workers.fleet_workers(fleet) {
                if let Some(head) = queue.holder_of(fleet, worker) {
                    assert!(
                        queue.headrooms(fleet).any(|hold| hold == (head, worker)),
                        "seed={} step={} ({context}): the worker index names {head:?} on {worker:?} without its hold",
                        self.seed,
                        self.step
                    );
                }
            }
            self.inc.scratch_pinned.clear();
            self.inc
                .scratch_pinned
                .extend(queue.headrooms(fleet).map(|(_, worker)| worker));
            let holds = self.inc.scratch_pinned.len();
            self.inc.scratch_pinned.sort_unstable();
            self.inc.scratch_pinned.dedup();
            assert_eq!(
                self.inc.scratch_pinned.len(),
                holds,
                "seed={} step={} ({context}): two holds pin one worker in fleet {fleet}",
                self.seed,
                self.step
            );
        }
    }

    fn check_worker_ledgers_incremental(&mut self, context: &str) {
        let workers = self.scheduler.workers();
        let attempts = self.scheduler.attempts();
        for &w_key in &self.inc.dirty.workers {
            let Some(worker) = workers.get(w_key) else {
                continue;
            };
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

    fn check_attempt_indices_incremental(&mut self, context: &str) {
        let now_tick = self.now().tick;
        let workers = self.scheduler.workers();
        let attempts = self.scheduler.attempts();
        let ops = self.scheduler.operations();
        let queue = self.scheduler.queue();

        for &att_key in &self.inc.dirty.attempts {
            if let Some(att) = attempts.get(att_key) {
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
                if let Some(cleanup) = att.backfill_cleanup_deadline() {
                    self.inc.cleanup_deadlines.insert(att_key);
                    if context == "on_timer" {
                        assert!(
                            cleanup > now_tick,
                            "seed={}: overdue cleanup is still charged to a connected worker",
                            self.seed
                        );
                    }
                } else {
                    self.inc.cleanup_deadlines.remove(&att_key);
                }
                if att.owns_operation() {
                    let op = ops.get(att.operation).expect("owned attempt op exists");
                    assert_eq!(op.stage, OperationStage::Running);
                    assert_eq!(attempts.active_for_operation(att.operation), Some(att_key));
                }

                if let Some(prev) = self.inc.attempts.get(&att_key)
                    && prev.worker != att.worker
                    && let Some(set) = self.inc.worker_attempts.get_mut(&prev.worker)
                {
                    set.remove(&att_key);
                }
                self.inc
                    .worker_attempts
                    .entry(att.worker)
                    .or_default()
                    .insert(att_key);
                self.inc.attempts.insert(
                    att_key,
                    TrackedAttempt {
                        worker: att.worker,
                        operation: att.operation,
                        id: att.id.clone(),
                    },
                );
            } else if let Some(prev) = self.inc.attempts.remove(&att_key) {
                self.inc.cleanup_deadlines.remove(&att_key);
                if let Some(set) = self.inc.worker_attempts.get_mut(&prev.worker) {
                    set.remove(&att_key);
                }
                assert_ne!(
                    attempts.lookup_id(&prev.id),
                    Some(att_key),
                    "seed={} step={} ({context}): removed attempt {att_key:?} leaked in id index",
                    self.seed,
                    self.step
                );
                assert!(
                    !attempts.worker_attempts(prev.worker).contains(&att_key),
                    "seed={} step={} ({context}): removed attempt {att_key:?} leaked in worker index",
                    self.seed,
                    self.step
                );
                assert_ne!(
                    attempts.active_for_operation(prev.operation),
                    Some(att_key),
                    "seed={} step={} ({context}): removed attempt {att_key:?} leaked as active op attempt",
                    self.seed,
                    self.step
                );
            }
        }

        assert_eq!(
            attempts.len(),
            self.inc.attempts.len(),
            "seed={} step={} ({context}): attempts table count drift",
            self.seed,
            self.step
        );
    }

    fn check_operations_and_queue_incremental(&mut self, context: &str) {
        self.inc.scratch_ops.clear();
        self.inc
            .scratch_ops
            .extend(self.inc.dirty.ops.iter().copied());
        let dirty_ops = std::mem::take(&mut self.inc.scratch_ops);
        for &op_key in &dirty_ops {
            self.check_dirty_operation(op_key, context);
        }
        self.inc.scratch_ops = dirty_ops;
        self.check_operation_and_queue_aggregates(context);
    }

    fn check_dirty_operation(&mut self, op_key: OperationKey, context: &str) {
        let ops = self.scheduler.operations();
        let queue = self.scheduler.queue();
        let attempts = self.scheduler.attempts();
        let workers = self.scheduler.workers();
        let actions_cfg = &self.scheduler.policy().actions;
        let fleet_count = self.catalog.len();
        let prev = self.inc.ops.get(&op_key).copied();

        let Some(op) = ops.get(op_key) else {
            self.check_removed_operation(op_key, prev, context);
            return;
        };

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

        let new_key = QueueKey::new(op.priority, op.seq, op_key);
        match op.stage {
            OperationStage::Queued => {
                assert!(attempts.active_for_operation(op_key).is_none());
                assert!(
                    queue.contains(None, new_key),
                    "seed={} step={} ({context}): queued op {op_key:?} missing from global queue",
                    self.seed,
                    self.step
                );
                for fleet in 0..fleet_count {
                    assert_eq!(
                        queue.contains(Some(fleet), new_key),
                        op.candidates.contains(fleet),
                        "seed={} step={} ({context}): queued op {op_key:?} fleet {fleet} membership mismatch",
                        self.seed,
                        self.step
                    );
                }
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

        if let Some(old) = prev
            && old.stage == OperationStage::Queued
            && (op.stage != OperationStage::Queued || old.queue_key != new_key)
        {
            self.assert_absent_from_queue(old.queue_key, old.candidates, context);
        }

        assert_eq!(ops.lookup_name(&op.name), Some(op_key));
        if !op.skip_cache_lookup {
            assert_eq!(
                ops.lookup_dedup(op.action_digest, &op.platform_key),
                Some(op_key)
            );
        }

        self.update_tracked_op_counts(
            op_key,
            prev,
            op.stage,
            op.skip_cache_lookup,
            op.candidates,
            new_key,
        );
    }

    fn check_removed_operation(
        &mut self,
        op_key: OperationKey,
        prev: Option<TrackedOp>,
        context: &str,
    ) {
        if self.op_initial_seq.contains_key(&op_key) {
            assert!(
                self.terminal_events.contains_key(&op_key),
                "seed={} step={} ({context}): removed operation {op_key:?} has no actor cleanup event",
                self.seed,
                self.step
            );
        }
        if let Some(old) = prev {
            if old.stage == OperationStage::Queued {
                self.assert_absent_from_queue(old.queue_key, old.candidates, context);
                self.inc.expected_queued -= 1;
                for fleet in old.candidates {
                    self.inc.expected_fleet_queued[fleet] -= 1;
                }
            }
            self.inc.expected_live_ops -= 1;
            if !old.skip_cache_lookup {
                self.inc.expected_dedup -= 1;
            }
        }
    }

    fn assert_absent_from_queue(&self, key: QueueKey, candidates: FleetSet, context: &str) {
        let queue = self.scheduler.queue();
        assert!(
            !queue.contains(None, key),
            "seed={} step={} ({context}): stale key {key:?} leaked in global queue",
            self.seed,
            self.step
        );
        for fleet in candidates {
            assert!(
                !queue.contains(Some(fleet), key),
                "seed={} step={} ({context}): stale key {key:?} leaked in fleet {fleet}",
                self.seed,
                self.step
            );
        }
    }

    fn update_tracked_op_counts(
        &mut self,
        op_key: OperationKey,
        prev: Option<TrackedOp>,
        stage: OperationStage,
        skip_cache_lookup: bool,
        candidates: FleetSet,
        queue_key: QueueKey,
    ) {
        if let Some(old) = prev {
            if old.stage == OperationStage::Queued {
                self.inc.expected_queued -= 1;
                for fleet in old.candidates {
                    self.inc.expected_fleet_queued[fleet] -= 1;
                }
            }
        } else {
            self.inc.expected_live_ops += 1;
            if !skip_cache_lookup {
                self.inc.expected_dedup += 1;
            }
        }
        if stage == OperationStage::Queued {
            self.inc.expected_queued += 1;
            for fleet in candidates {
                self.inc.expected_fleet_queued[fleet] += 1;
            }
        }
        self.inc.ops.insert(
            op_key,
            TrackedOp {
                stage,
                skip_cache_lookup,
                candidates,
                queue_key,
                pending: prev.and_then(|old| old.pending),
                scan_fleet: prev.and_then(|old| old.scan_fleet),
            },
        );
    }

    fn check_operation_and_queue_aggregates(&self, context: &str) {
        let ops = self.scheduler.operations();
        let queue = self.scheduler.queue();
        // Pigeonhole checks: exact membership for all live ops plus matching counts proves zero
        // leaked or missing entries across ops, dedup, global queue, and every fleet view.
        assert_eq!(
            ops.len(),
            self.inc.expected_live_ops,
            "seed={} step={} ({context}): live operations count drift",
            self.seed,
            self.step
        );
        assert_eq!(
            ops.dedup_len(),
            self.inc.expected_dedup,
            "seed={} step={} ({context}): dedup map leaked stale/terminal entry",
            self.seed,
            self.step
        );
        assert_eq!(
            queue.len(),
            self.inc.expected_queued,
            "seed={} step={} ({context}): global queue length drift",
            self.seed,
            self.step
        );
        for fleet in 0..self.catalog.len() {
            assert_eq!(
                queue.fleet_len(fleet),
                self.inc.expected_fleet_queued[fleet],
                "seed={} step={} ({context}): fleet {fleet} queue length drift",
                self.seed,
                self.step
            );
        }
    }

    fn check_replacement_cordons_incremental(&self, context: &str) {
        let workers = self.scheduler.workers();
        let cordons = self.scheduler.cordons();
        for &w_key in &self.inc.dirty.workers {
            let Some(worker) = workers.get(w_key) else {
                continue;
            };
            if !cordons.is_replacing(worker.fleet, &worker.instance) {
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

    fn check_capacity_incremental(&mut self, context: &str) {
        self.sync_observed_capacity(context);
        let capacity = self.scheduler.capacity();
        let fleets = capacity.current().fleets();
        let observed = capacity.memory_observed();
        let ops = self.scheduler.operations();
        for &key in &self.inc.dirty.ops {
            let Some(op) = ops.get(key) else {
                continue;
            };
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

    fn sync_observed_capacity(&mut self, context: &str) {
        let capacity = self.scheduler.capacity();
        capacity.observed_capacity(&mut self.observed_rows);
        if self.observed_rows.is_empty() {
            assert!(
                self.declared_observed.is_empty(),
                "seed={} step={} ({context}): a declared observation was forgotten",
                self.seed,
                self.step
            );
        } else {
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
        }
        let fleets = capacity.current().fleets();
        let observed = capacity.memory_observed();
        let mut memory_changed = self.fleet_memory.len() != fleets.len();
        if !memory_changed {
            for (fleet, properties) in fleets.iter().enumerate() {
                let entry = (
                    properties.capacity(property::MEMORY_KB).unwrap_or(0),
                    observed.contains(fleet),
                );
                if self.fleet_memory[fleet] != entry {
                    memory_changed = true;
                    break;
                }
            }
        }
        if memory_changed {
            if !self.fleet_memory.is_empty() && self.inc.expected_live_ops > 0 {
                self.metrics.capacity_refits += 1;
            }
            self.fleet_memory.clear();
            self.fleet_memory
                .extend(fleets.iter().enumerate().map(|(fleet, properties)| {
                    (
                        properties.capacity(property::MEMORY_KB).unwrap_or(0),
                        observed.contains(fleet),
                    )
                }));
        }
    }

    fn check_pending_cells_incremental(&mut self, context: &str) {
        let ops = self.scheduler.operations();
        let queue = self.scheduler.queue();

        for &op_key in self.inc.dirty.ops.iter().chain(&self.inc.dirty.pending_ops) {
            let Some(tracked) = self.inc.ops.get_mut(&op_key) else {
                continue;
            };
            let Some(op) = ops.get(op_key) else {
                if let Some((old_tier, old_reason, old_tick)) = tracked.pending.take() {
                    self.inc.pending_members[old_tier][old_reason].remove(&(old_tick, op_key));
                }
                self.inc.ops.remove(&op_key);
                continue;
            };
            let next_pending = (op.stage == OperationStage::Queued)
                .then(|| queue.pending_reason(op))
                .flatten()
                .map(|reason| {
                    (
                        PriorityTier::from_priority(op.priority).dispatch_index(),
                        pending_reason_index(reason),
                        op.queued_at.tick,
                    )
                });
            if tracked.pending != next_pending {
                if let Some((old_tier, old_reason, old_tick)) = tracked.pending {
                    self.inc.pending_members[old_tier][old_reason].remove(&(old_tick, op_key));
                }
                if let Some((tier, reason_idx, tick)) = next_pending {
                    self.inc.pending_members[tier][reason_idx].insert((tick, op_key));
                }
                tracked.pending = next_pending;
            }
            let next_scan_fleet = (op.stage == OperationStage::Queued)
                .then(|| queue.pending_scan_fleet(op))
                .flatten();
            if next_scan_fleet != tracked.scan_fleet {
                if let Some(fleet) = next_scan_fleet {
                    self.inc.stamped_by_fleet[fleet].push(op_key);
                }
                tracked.scan_fleet = next_scan_fleet;
            }
        }

        for (tier, reason, count, oldest) in queue.pending_cells() {
            let members =
                &self.inc.pending_members[tier.dispatch_index()][pending_reason_index(reason)];
            let expected_count = u64::try_from(members.len()).expect("fits u64");
            let expected_oldest = members.first().map(|&(tick, _)| tick);
            assert_eq!(
                count, expected_count,
                "seed={} step={} ({context}): {tier:?}/{reason} count {count}, oldest {oldest:?}, expected ({expected_count}, {expected_oldest:?})",
                self.seed, self.step
            );
            match oldest {
                OldestQueued::Empty => assert_eq!(
                    count, 0,
                    "seed={} step={} ({context}): {tier:?}/{reason} reported Empty with count {count}",
                    self.seed, self.step
                ),
                OldestQueued::Since(tick) => assert_eq!(
                    Some(tick),
                    expected_oldest,
                    "seed={} step={} ({context}): {tier:?}/{reason} oldest {tick:?} != {expected_oldest:?}",
                    self.seed,
                    self.step
                ),
                OldestQueued::Unknown => assert!(
                    count > 0,
                    "seed={} step={} ({context}): {tier:?}/{reason} reported Unknown with count 0",
                    self.seed,
                    self.step
                ),
            }
        }
    }

    fn sync_worker_and_hold_shadows(&mut self) {
        let workers = self.scheduler.workers();
        let cordons = self.scheduler.cordons();
        let queue = self.scheduler.queue();
        let fleet_count = self.catalog.len();

        for &w_key in &self.inc.dirty.workers {
            if let Some(worker) = workers.get(w_key) {
                self.inc.workers.insert(
                    w_key,
                    WorkerFingerprint {
                        fleet: worker.fleet,
                        instance: Arc::clone(&worker.instance),
                        capacity: worker.ledger.capacity(),
                        reserved: worker.ledger.reserved(),
                        inflight_attempts: worker.inflight_attempts,
                        gate_running: worker.gate_running,
                        drain: worker.drain(),
                        disk_hold: worker.has_disk_hold(),
                        single_use_exhausted: worker.is_single_use_exhausted(),
                        environment: worker.environment().cloned(),
                    },
                );
                let key = (worker.fleet, Arc::clone(&worker.instance));
                if cordons.is_replacing(worker.fleet, &worker.instance) {
                    self.inc.replacing.insert(key);
                } else {
                    self.inc.replacing.remove(&key);
                }
            } else {
                self.inc.workers.remove(&w_key);
                self.inc.worker_attempts.remove(&w_key);
            }
        }

        for fleet in self.inc.dirty.fleets {
            if fleet < fleet_count {
                for &(head, _, _) in &self.inc.fleet_holds[fleet] {
                    self.inc.head_workers.remove(&head.key);
                }
                self.inc.fleet_holds[fleet].clear();
                self.inc.fleet_holds[fleet].extend(
                    queue.headrooms(fleet).map(|(head, worker)| {
                        (head, worker, queue.backfill_lease_bound(fleet, head))
                    }),
                );
                for &(head, worker, _) in &self.inc.fleet_holds[fleet] {
                    self.inc.head_workers.insert(head.key, worker);
                }
            }
        }
    }
}
