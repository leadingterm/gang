//! Distributed operation-driven and worker-driven placement (`ADR-60` / §5.4).
//!
//! No packing or placement configuration knob exists:
//! - **Operation-driven:** selects the highest-preference candidate fleet with an eligible worker;
//!   within that fleet prefers workers not held for other heads, then the lowest CPU load
//!   fraction (exact integer cross-product), fewest running gate-tier attempts, least recently
//!   assigned, then ascending `WorkerId`.
//! - **Queued dispatch:** shares each fleet across priority tiers with weighted round robin,
//!   preserving `(Reverse(priority), seq, OperationKey)` within each tier. Worker-driven scans
//!   use the same order and skip budget as fleet-wide scans.
//! - **Headroom:** an aged tier head can drain one worker while other workers continue backfill.
//!   The first feasible fair candidate may also take an eager hold.

use std::cmp::Ordering;

use gang_types::ActionResources;

use crate::backfill::{Backfill, BackfillKind};
use crate::ledger::WorkerLedger;
use crate::operations::{Operation, OperationKey, OperationStage, Operations};
use crate::pending::Block;
use crate::qos;
use crate::queue::{HeadroomRelease, NO_CURSOR, OperationQueue, QueueKey, ScanCursor};
use crate::workers::{Worker, WorkerKey, WorkerRegistry};

/// Which part of a placement scan found an assignment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanSegment {
    /// The head of the queue: the segment that installs headroom holds, and the only one for
    /// operation- and worker-driven placement.
    Head,
    /// The continuation after the head segment ran out of budget, which only gets capacity the
    /// head segment could not use.
    Resume,
}

impl ScanSegment {
    /// The segment as a log and metric label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Head => "head",
            Self::Resume => "resume",
        }
    }
}

/// A committed assignment emitted by operation-driven or worker-driven placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlacedAssignment {
    /// Key of the operation moved to [`OperationStage::Running`].
    pub operation: OperationKey,
    /// Key of the worker whose ledger now holds the reservation.
    pub worker: WorkerKey,
    /// Resource reservation held for this attempt.
    pub reservation: ActionResources,
    /// Priority of the operation at dispatch time.
    pub priority: i32,
    /// Out-of-band `cgroup` v2 `cpu.weight` for this attempt.
    pub cpu_weight: gang_types::CpuWeight,
    /// Whether this attempt's CPU reservation is protected from reclamation.
    pub guaranteed: bool,
    /// Monotonic assignment sequence for this worker.
    pub assign_seq: u64,
    /// Whether this assignment filled capacity while a headroom hold was active.
    pub backfill: Option<BackfillKind>,
    /// Which part of the queue scan found it.
    pub segment: ScanSegment,
    pub(crate) backfill_head_timing: Option<(std::time::Duration, std::time::Duration)>,
}

/// Returns `true` when `worker` is eligible to execute `op` right now.
#[must_use]
pub fn is_eligible(worker: &Worker, op: &Operation) -> bool {
    check_worker(worker, op).is_ok()
}

fn check_worker(worker: &Worker, op: &Operation) -> Result<(), Block> {
    let tier = qos::classify(op.priority);
    if worker.drain.blocks_assignment()
        || !worker.is_compatible()
        || worker.is_single_use_exhausted()
        || !matches!(op.stage, OperationStage::Queued)
        || !op.candidates.contains(worker.fleet)
    {
        return Err(Block::NoFittingWorker);
    }
    let free = worker.ledger.free();
    if !worker.has_inflight_slot() || op.reservation.memory > free.memory {
        return Err(Block::NoFittingWorker);
    }
    if worker.has_disk_hold() || op.reservation.disk > free.disk {
        return Err(Block::Disk);
    }
    if worker.is_cpu_blocked(tier) {
        return Err(Block::CpuSaturation);
    }
    if op.reservation.cpu_millicores > worker.effective_cpu_free(tier) {
        return Err(if op.reservation.cpu_millicores <= free.cpu_millicores {
            Block::CpuSaturation
        } else {
            Block::NoFittingWorker
        });
    }
    Ok(())
}

/// Ranks two eligible workers within the same candidate fleet (smaller = more preferred).
///
/// Order:
/// 1. Lowest effective reserved or observed CPU fraction (exact `u128` cross-product)
/// 2. Fewest running gate-tier attempts
/// 3. Least recently assigned (`last_assigned_seq`)
/// 4. Ascending `WorkerId`
#[must_use]
pub fn compare_workers(left: &Worker, right: &Worker) -> Ordering {
    let load = |worker: &Worker| {
        let reserved = worker.ledger.reserved().cpu_millicores;
        worker.live_load.map_or(reserved, |load| {
            reserved.max(
                load.observed_cpu_millicores
                    .saturating_add(worker.dispatched_since_load_cpu),
            )
        })
    };
    crate::ledger::cmp_reserved_cpu_fraction(
        load(left),
        left.ledger.capacity().cpu_millicores,
        load(right),
        right.ledger.capacity().cpu_millicores,
    )
    .then_with(|| left.gate_running.cmp(&right.gate_running))
    .then_with(|| left.last_assigned_seq.cmp(&right.last_assigned_seq))
    .then_with(|| left.id.cmp(&right.id))
}

/// Selects the best eligible worker for `op` across its candidate fleets in preference order.
#[must_use]
pub fn select_worker_for_operation(op: &Operation, workers: &WorkerRegistry) -> Option<WorkerKey> {
    select_worker(op, workers, None).ok()
}

fn select_worker(
    op: &Operation,
    workers: &WorkerRegistry,
    queued: Option<(&OperationQueue, QueueKey)>,
) -> Result<WorkerKey, Block> {
    if !matches!(op.stage, OperationStage::Queued) {
        return Err(Block::NoFittingWorker);
    }
    let mut blocked = Block::NoFittingWorker;
    for fleet in op.candidates {
        if queued.is_some_and(|(queue, entry)| !allows_held_dispatch(queue, op, entry, fleet)) {
            blocked = blocked.prefer(Block::NoTierCredit);
            continue;
        }
        match select_fleet_worker(op, fleet, workers, queued) {
            Ok(worker) => return Ok(worker),
            Err(reason) => blocked = blocked.prefer(reason),
        }
    }
    Err(blocked)
}

fn select_worker_up_to_fleet(
    op: &Operation,
    scanned_fleet: usize,
    workers: &WorkerRegistry,
    queue: &OperationQueue,
    entry: QueueKey,
) -> Result<WorkerKey, Block> {
    if !matches!(op.stage, OperationStage::Queued) {
        return Err(Block::NoFittingWorker);
    }
    let mut blocked = Block::NoFittingWorker;
    for fleet in op.candidates {
        if fleet > scanned_fleet {
            break;
        }
        if fleet != scanned_fleet && !queue.allows_dispatch_on_fleet(fleet, entry.priority.0) {
            blocked = blocked.prefer(Block::NoTierCredit);
            continue;
        }
        match select_fleet_worker(op, fleet, workers, Some((queue, entry))) {
            Ok(worker) => return Ok(worker),
            Err(reason) => blocked = blocked.prefer(reason),
        }
    }
    Err(blocked)
}

fn select_fleet_worker(
    op: &Operation,
    fleet: usize,
    workers: &WorkerRegistry,
    queued: Option<(&OperationQueue, QueueKey)>,
) -> Result<WorkerKey, Block> {
    let mut best: Option<(WorkerKey, &Worker, bool)> = None;
    let mut blocked = Block::NoFittingWorker;
    for &worker_key in workers.fleet_workers(fleet) {
        let Some(worker) = workers.get(worker_key) else {
            continue;
        };
        if let Err(reason) = check_worker(worker, op) {
            blocked = blocked.prefer(reason);
            continue;
        }
        let held = queued.and_then(|(queue, entry)| other_head(queue, entry, worker_key, fleet));
        if let Some((_, entry)) = queued
            && let Some(head) = held.filter(|head| entry.tier() <= head.tier())
        {
            blocked = blocked.prefer(Block::HeldBy {
                head,
                worker: worker_key,
            });
            continue;
        }
        if best.is_none_or(|(_, current, current_held)| {
            held.is_some()
                .cmp(&current_held)
                .then_with(|| compare_workers(worker, current))
                .is_lt()
        }) {
            best = Some((worker_key, worker, held.is_some()));
        }
    }
    best.map(|(key, _, _)| key).ok_or(blocked)
}

fn fits_total(worker: &Worker, op: &Operation) -> bool {
    can_drain(worker)
        && op.candidates.contains(worker.fleet)
        && WorkerLedger::new(worker.ledger.capacity()).fits(op.reservation)
}

fn can_drain(worker: &Worker) -> bool {
    !worker.drain.blocks_assignment()
        && worker.is_compatible()
        && (!worker.is_single_use()
            || (!worker.is_single_use_exhausted() && worker.inflight_attempts == 0))
}

fn can_start_drain(worker: &Worker, op: &Operation) -> bool {
    !worker.has_disk_hold() && fits_total(worker, op)
}

fn other_head(
    queue: &OperationQueue,
    entry: QueueKey,
    worker_key: WorkerKey,
    fleet: usize,
) -> Option<QueueKey> {
    queue
        .headrooms(fleet)
        .find_map(|(head, held)| (held == worker_key && head != entry).then_some(head))
}

fn allows_held_dispatch(
    queue: &OperationQueue,
    op: &Operation,
    entry: QueueKey,
    fleet: usize,
) -> bool {
    queue.allows_dispatch_on_fleet(fleet, entry.priority.0) || !already_held(queue, entry, op)
}

fn protects_cpu(op: &Operation) -> bool {
    op.has_explicit_cpu_floor && qos::classify(op.priority) != qos::PriorityTier::Background
}

/// Hold one worker for a blocked runnable action. Reuse the same worker until it drains;
/// choosing the currently emptiest worker on every pass would let the hold move forever.
///
/// Returns `true` if `op` is feasible on `scanned_fleet` (either already holding it or fitting an
/// empty worker there), so bounded queue scans stop attempting holds for later candidates.
fn hold_headroom(
    entry: QueueKey,
    op: &Operation,
    queue: &mut OperationQueue,
    workers: &WorkerRegistry,
    scanned_fleet: Option<usize>,
) -> bool {
    if select_worker_for_operation(op, workers).is_some() {
        return false;
    }
    if let Some(fleet) = scanned_fleet
        && queue.headrooms(fleet).any(|(head, _)| head == entry)
    {
        return true;
    }
    if already_held(queue, entry, op) {
        return false;
    }
    let mut feasible_on_scanned = false;
    for fleet in op.candidates {
        let eligible = workers
            .fleet_workers(fleet)
            .iter()
            .filter_map(|&key| workers.get(key))
            .any(|worker| can_start_drain(worker, op));
        if !eligible {
            continue;
        }
        let is_scanned = scanned_fleet == Some(fleet);
        if is_scanned {
            feasible_on_scanned = true;
        }
        if (entry.tier().is_gate() || queue.headroom(fleet).is_none())
            && (is_scanned || queue.is_eager_head(fleet, entry))
            && start_headroom(fleet, entry, op, queue, workers)
        {
            return feasible_on_scanned;
        }
    }
    feasible_on_scanned
}

fn already_held(queue: &OperationQueue, entry: QueueKey, op: &Operation) -> bool {
    op.candidates.into_iter().any(|fleet| {
        queue
            .tier_hold(fleet, entry.tier())
            .is_some_and(|(head, _)| head == entry)
    })
}

fn fleet_hold_limit(fleet: usize, workers: &WorkerRegistry) -> usize {
    workers
        .fleet_workers(fleet)
        .iter()
        .filter_map(|&key| workers.get(key))
        .filter(|worker| can_drain(worker))
        .count()
        .saturating_sub(1)
        .max(1)
}

fn start_headroom(
    fleet: usize,
    head: QueueKey,
    op: &Operation,
    queue: &mut OperationQueue,
    workers: &WorkerRegistry,
) -> bool {
    let tier = head.tier();
    if !queue.can_hold_headroom(fleet, tier)
        || !queue.allows_dispatch_on_fleet(fleet, head.priority.0)
    {
        return false;
    }
    let capped = queue.headroom(fleet).is_some()
        && queue.headrooms(fleet).count() >= fleet_hold_limit(fleet, workers);
    if capped && !tier.is_gate() {
        return false;
    }
    let occupied = |key| {
        queue
            .headrooms(fleet)
            .find_map(|(held, worker)| (worker == key).then(|| held.tier()))
    };
    let best = workers
        .fleet_workers(fleet)
        .iter()
        .copied()
        .filter_map(|key| workers.get(key).map(|worker| (key, worker, occupied(key))))
        .filter(|(_, worker, held)| {
            can_start_drain(worker, op) && (held.is_none() || tier.is_gate())
        })
        .min_by(|(_, left, left_held), (_, right, right_held)| {
            left_held
                .is_some()
                .cmp(&right_held.is_some())
                .then_with(|| compare_workers(left, right))
        });
    let Some((key, _, occupied_tier)) = best else {
        return false;
    };
    let displaced = occupied_tier.or_else(|| {
        capped
            .then(|| queue.headrooms(fleet).last().map(|(held, _)| held.tier()))
            .flatten()
    });
    if let Some(displaced) = displaced {
        queue.clear_headroom(fleet, displaced, HeadroomRelease::Displaced);
    }
    queue.hold_headroom(fleet, head, key);
    true
}

fn refresh_headroom(queue: &mut OperationQueue, operations: &Operations, workers: &WorkerRegistry) {
    for fleet in 0..queue.fleet_count() {
        let singleton = workers.fleet_workers(fleet).len() == 1;
        for tier in qos::PriorityTier::DISPATCH_ORDER {
            let Some((head, pinned_worker)) = queue.tier_hold(fleet, tier) else {
                continue;
            };
            let feasible = operations
                .get(head.key)
                .zip(workers.get(pinned_worker))
                .is_some_and(|(op, worker)| {
                    op.stage == OperationStage::Queued && fits_total(worker, op)
                });
            if !feasible {
                queue.clear_headroom(fleet, tier, HeadroomRelease::Ineligible);
            } else if singleton && !queue.allows_dispatch_on_fleet(fleet, head.priority.0) {
                queue.clear_headroom(fleet, tier, HeadroomRelease::Yielded);
            }
        }
        let hold_count = queue.headrooms(fleet).count();
        if hold_count > 1 {
            let excess = hold_count.saturating_sub(fleet_hold_limit(fleet, workers));
            for _ in 0..excess {
                let Some((head, _)) = queue.headrooms(fleet).last() else {
                    break;
                };
                queue.clear_headroom(fleet, head.tier(), HeadroomRelease::Capacity);
            }
        }
    }
}

fn protect_aged_heads(
    fleet: usize,
    queue: &mut OperationQueue,
    operations: &Operations,
    workers: &WorkerRegistry,
) {
    for tier in qos::PriorityTier::DISPATCH_ORDER {
        protect_aged_head(fleet, tier, queue, operations, workers);
    }
}

fn protect_aged_head(
    fleet: usize,
    tier: qos::PriorityTier,
    queue: &mut OperationQueue,
    operations: &Operations,
    workers: &WorkerRegistry,
) {
    let head = queue
        .can_hold_headroom(fleet, tier)
        .then(|| {
            queue.aging_candidates(fleet, tier).find_map(|head| {
                let op = operations.get(head.key)?;
                (queue.allows_dispatch_on_fleet(fleet, head.priority.0)
                    && !already_held(queue, head, op)
                    && workers
                        .fleet_workers(fleet)
                        .iter()
                        .filter_map(|&key| workers.get(key))
                        .any(|worker| can_start_drain(worker, op)))
                .then_some((head, op))
            })
        })
        .flatten();
    if !queue.can_age_head(fleet, tier, head.map(|(_, op)| op.queued_since.tick)) {
        return;
    }
    let Some((head, op)) = head else {
        return;
    };
    if select_worker_for_operation(op, workers).is_none() {
        start_headroom(fleet, head, op, queue, workers);
    }
}

/// Attempts to place a single queued operation (`op_key`) onto its best eligible worker.
///
/// On success, reserves on the worker's ledger, removes `op_key` from all queue indices, marks the
/// operation [`OperationStage::Running`], and returns the [`PlacedAssignment`].
pub fn place_operation(
    op_key: OperationKey,
    operations: &mut Operations,
    queue: &mut OperationQueue,
    workers: &mut WorkerRegistry,
) -> Option<PlacedAssignment> {
    place_with_backfill(op_key, operations, queue, workers, None)
}

pub(crate) fn place_with_backfill(
    op_key: OperationKey,
    operations: &mut Operations,
    queue: &mut OperationQueue,
    workers: &mut WorkerRegistry,
    backfill: Option<&mut Backfill<'_>>,
) -> Option<PlacedAssignment> {
    refresh_headroom(queue, operations, workers);
    let op = operations.get(op_key)?;
    let entry = QueueKey::new(op.priority, op.seq, op_key);
    for fleet in op.candidates {
        protect_aged_heads(fleet, queue, operations, workers);
    }
    let selection = select_worker(op, workers, Some((queue, entry)));
    let (worker_key, fill) =
        match resolve_backfill(selection, op, operations, queue, workers, backfill) {
            Ok(worker) => worker,
            Err(reason) => {
                let _ = hold_headroom(entry, op, queue, workers, None);
                let fleet = match reason {
                    Block::HeldBy { worker, .. } => workers.get(worker).map(|worker| worker.fleet),
                    _ => None,
                };
                queue.record_block(operations, entry, fleet, reason);
                return None;
            }
        };
    let mut assignment = commit_operation(op_key, worker_key, operations, queue, workers)?;
    assignment.backfill = fill;
    Some(assignment)
}

fn resolve_backfill(
    selection: Result<WorkerKey, Block>,
    op: &Operation,
    operations: &Operations,
    queue: &mut OperationQueue,
    workers: &WorkerRegistry,
    backfill: Option<&mut Backfill<'_>>,
) -> Result<(WorkerKey, Option<BackfillKind>), Block> {
    match (selection, backfill) {
        (Ok(worker), Some(_)) => {
            let fill = workers.get(worker).and_then(|record| {
                (queue.headroom(record.fleet).is_some()
                    && !queue
                        .headrooms(record.fleet)
                        .any(|(_, held)| held == worker))
                .then_some(BackfillKind::Extra)
            });
            Ok((worker, fill))
        }
        (Ok(worker), None) => Ok((worker, None)),
        (Err(reason), Some(backfill)) => backfill.try_place(reason, op, operations, queue, workers),
        (Err(reason), None) => Err(reason),
    }
}

fn commit_operation(
    op_key: OperationKey,
    worker_key: WorkerKey,
    operations: &mut Operations,
    queue: &mut OperationQueue,
    workers: &mut WorkerRegistry,
) -> Option<PlacedAssignment> {
    let op = operations.get(op_key)?;
    let reservation = op.reservation;
    let priority = op.priority;
    let cpu_weight = op.cpu_weight;
    let tier = qos::classify(priority);
    let guaranteed = protects_cpu(op);
    let candidates = op.candidates;
    let entry = QueueKey::new(priority, op.seq, op_key);
    let fleet = workers.get(worker_key)?.fleet;
    let backfill_head_timing = queue.last_backfill_shadow(fleet, entry).map(|shadow| {
        let now = queue.placement_tick();
        (
            now.saturating_duration_since(op.queued_since.tick),
            now.saturating_duration_since(shadow),
        )
    });

    if workers
        .commit_assignment(worker_key, reservation, tier, guaranteed)
        .is_err()
    {
        return None;
    }
    queue.record_dispatch(fleet, priority);
    queue.fulfill_headroom(entry, candidates);
    operations.mark_running(op_key, queue);
    let assign_seq = workers.get(worker_key)?.last_assigned_seq;

    Some(PlacedAssignment {
        operation: op_key,
        worker: worker_key,
        reservation,
        priority,
        cpu_weight,
        guaranteed,
        assign_seq,
        backfill: None,
        segment: ScanSegment::Head,
        backfill_head_timing,
    })
}

/// Scans this worker's fleet in tier-fair order, assigning fitting operations until the worker
/// is full or `scan_limit` non-fitting entries are skipped across all tiers.
///
/// Reuses `out` (clearing it first) to avoid heap allocations in steady state.
pub fn scan_queue_for_worker(
    worker_key: WorkerKey,
    scan_limit: usize,
    operations: &mut Operations,
    queue: &mut OperationQueue,
    workers: &mut WorkerRegistry,
    out: &mut Vec<PlacedAssignment>,
) {
    scan_queue(
        ScanTarget::Worker(worker_key),
        scan_limit,
        operations,
        queue,
        workers,
        out,
        None,
    );
}

#[cfg(test)]
fn scan_queue_for_fleet(
    fleet: usize,
    scan_limit: usize,
    operations: &mut Operations,
    queue: &mut OperationQueue,
    workers: &mut WorkerRegistry,
    out: &mut Vec<PlacedAssignment>,
) {
    scan_queue(
        ScanTarget::Fleet(fleet),
        scan_limit,
        operations,
        queue,
        workers,
        out,
        None,
    );
}

#[derive(Clone, Copy)]
pub(crate) enum ScanTarget {
    Worker(WorkerKey),
    Fleet(usize),
}

impl ScanTarget {
    fn fleet(self, workers: &WorkerRegistry) -> Option<usize> {
        match self {
            Self::Worker(key) => workers
                .get(key)
                .filter(|worker| worker.is_available_for_dispatch())
                .map(|worker| worker.fleet),
            Self::Fleet(fleet) => Some(fleet),
        }
    }

    fn select_worker(
        self,
        op: &Operation,
        workers: &WorkerRegistry,
        queue: &OperationQueue,
        entry: QueueKey,
    ) -> Result<WorkerKey, Block> {
        match self {
            Self::Worker(key) => {
                let worker = workers.get(key).ok_or(Block::NoFittingWorker)?;
                let fleet = worker.fleet;
                check_worker(worker, op)?;
                match other_head(queue, entry, key, fleet) {
                    Some(head) if entry.tier() > head.tier() => Ok(select_fleet_worker(
                        op,
                        fleet,
                        workers,
                        Some((queue, entry)),
                    )
                    .ok()
                    .filter(|&candidate| other_head(queue, entry, candidate, fleet).is_none())
                    .unwrap_or(key)),
                    Some(head) => Err(Block::HeldBy { head, worker: key }),
                    None => Ok(key),
                }
            }
            Self::Fleet(fleet) => select_worker_up_to_fleet(op, fleet, workers, queue, entry),
        }
    }

    fn is_full(self, workers: &WorkerRegistry) -> bool {
        match self {
            Self::Worker(key) => workers.get(key).is_none_or(|worker| {
                !worker.has_inflight_slot() || worker.ledger.is_completely_full()
            }),
            Self::Fleet(fleet) => workers.fleet_workers(fleet).iter().all(|&key| {
                workers.get(key).is_none_or(|worker| {
                    !worker.is_available_for_dispatch()
                        || !worker.has_inflight_slot()
                        || worker.ledger.is_completely_full()
                })
            }),
        }
    }
}

pub(crate) fn scan_queue(
    target: ScanTarget,
    scan_limit: usize,
    operations: &mut Operations,
    queue: &mut OperationQueue,
    workers: &mut WorkerRegistry,
    out: &mut Vec<PlacedAssignment>,
    backfill: Option<&mut Backfill<'_>>,
) {
    out.clear();
    refresh_headroom(queue, operations, workers);
    let Some(fleet) = target.fleet(workers) else {
        return;
    };
    queue.begin_scan(fleet);
    protect_aged_heads(fleet, queue, operations, workers);
    let fleet_scan = matches!(target, ScanTarget::Fleet(_));
    let mut target = target;
    for tier in qos::PriorityTier::DISPATCH_ORDER {
        let Some((head, worker)) = queue.tier_hold(fleet, tier) else {
            continue;
        };
        if matches!(target, ScanTarget::Worker(key) if key != worker) {
            continue;
        }
        let worker_check = workers
            .get(worker)
            .zip(operations.get(head.key))
            .ok_or(Block::NoFittingWorker)
            .and_then(|(worker, op)| check_worker(worker, op));
        if let Err(reason) = worker_check {
            queue.record_block(operations, head, Some(fleet), reason);
            continue;
        }
        if !queue.allows_dispatch_on_fleet(fleet, head.priority.0) {
            queue.record_block(operations, head, Some(fleet), Block::NoTierCredit);
            target = ScanTarget::Fleet(fleet);
            continue;
        }
        if let Some(assignment) = commit_operation(head.key, worker, operations, queue, workers) {
            out.push(assignment);
        }
    }
    // The head segment inspects at most `scan_limit` blocked entries from the head of every tier.
    // Only when it runs out of budget does a fleet scan continue, with a budget of its own, from
    // where the previous continuation stopped. Placeable work behind a long run of blocked
    // entries is therefore reached in bounded time, yet it only gets capacity the head segment
    // could not use, and the work per scan is at most twice the limit.
    let resumable = fleet_scan;
    let mut scan = Scan {
        target,
        fleet,
        limit: scan_limit,
        operations,
        queue,
        workers,
        out,
        backfill,
        saw_feasible: [false; 2],
    };
    let mut head_end = NO_CURSOR;
    let cursor = match scan.segment(ScanSegment::Head, &mut head_end) {
        SegmentEnd::Exhausted if resumable => {
            let mut resume = resume_start(scan.queue.scan_cursor(fleet), head_end);
            match scan.segment(ScanSegment::Resume, &mut resume) {
                SegmentEnd::Exhausted | SegmentEnd::Full => Some(resume),
                SegmentEnd::End => Some(NO_CURSOR),
            }
        }
        SegmentEnd::Exhausted | SegmentEnd::Full => None,
        SegmentEnd::End => Some(NO_CURSOR),
    };
    if let (true, Some(cursor)) = (resumable, cursor) {
        scan.queue.set_scan_cursor(fleet, cursor);
    }
}

/// How one segment of a placement scan ended.
enum SegmentEnd {
    /// It inspected `scan_limit` blocked entries.
    Exhausted,
    /// The scan target has no room left.
    Full,
    /// It reached the end of the queue.
    End,
}

/// One placement scan of a fleet, split into segments that share its state.
struct Scan<'a, 'b> {
    target: ScanTarget,
    fleet: usize,
    limit: usize,
    operations: &'a mut Operations,
    queue: &'a mut OperationQueue,
    workers: &'a mut WorkerRegistry,
    out: &'a mut Vec<PlacedAssignment>,
    backfill: Option<&'a mut Backfill<'b>>,
    saw_feasible: [bool; 2],
}

impl Scan<'_, '_> {
    /// Places entries from after `previous` until the budget runs out, the target is full or the
    /// queue ends, leaving `previous` at the last entry inspected.
    fn segment(&mut self, segment: ScanSegment, previous: &mut ScanCursor) -> SegmentEnd {
        let mut skipped = 0_usize;
        while let Some(entry) = self.queue.fleet_next_for_dispatch(self.fleet, previous) {
            previous[qos::PriorityTier::from_priority(entry.priority.0).dispatch_index()] =
                Some(entry);
            let Some(op) = self.operations.get(entry.key) else {
                continue;
            };
            let selection = self
                .target
                .select_worker(op, self.workers, self.queue, entry);
            let (worker_key, fill) = match resolve_backfill(
                selection,
                op,
                self.operations,
                self.queue,
                self.workers,
                self.backfill.as_deref_mut(),
            ) {
                Ok(worker) => worker,
                Err(reason) => {
                    if segment == ScanSegment::Head {
                        // A hold belongs to the first feasible blocked entry of its tier, which
                        // only the head segment can identify.
                        let seen = &mut self.saw_feasible[usize::from(entry.tier().is_gate())];
                        if !*seen
                            && hold_headroom(entry, op, self.queue, self.workers, Some(self.fleet))
                        {
                            *seen = true;
                        }
                    }
                    self.queue
                        .record_block(self.operations, entry, Some(self.fleet), reason);
                    skipped = skipped.saturating_add(1);
                    if skipped >= self.limit {
                        if segment == ScanSegment::Head {
                            self.queue.yield_scan(self.fleet, entry.priority.0);
                        }
                        return SegmentEnd::Exhausted;
                    }
                    continue;
                }
            };
            if let Some(mut assignment) = commit_operation(
                entry.key,
                worker_key,
                self.operations,
                self.queue,
                self.workers,
            ) {
                assignment.backfill = fill;
                assignment.segment = segment;
                self.out.push(assignment);
            }
            if self.target.is_full(self.workers) {
                return SegmentEnd::Full;
            }
        }
        SegmentEnd::End
    }
}

/// Where the resume segment starts: after both the previous continuation and the head segment.
fn resume_start(cursor: ScanCursor, head_end: ScanCursor) -> ScanCursor {
    std::array::from_fn(|tier| cursor[tier].max(head_end[tier]))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::num::NonZeroU32;
    use std::sync::Arc;
    use std::time::Duration;

    use gang_clock::{Tick, Timestamp};
    use gang_types::{
        ActionResources, Bytes, Digest, FleetActionPolicy, FleetCatalog, FleetName,
        FleetProperties, FleetSet, InstanceId, Isa, OperationName, Resources,
    };

    use super::*;
    use crate::operations::{AdmitOutcome, NewOperation, Now, canonical_platform_key};
    use crate::workers::WorkerRegistration;

    fn now(secs: u64) -> Now {
        Now {
            tick: Tick::from_elapsed(Duration::from_secs(secs)),
            wall: Timestamp::from_unix_millis(secs * 1_000),
        }
    }

    fn fleet_props(name: &str) -> FleetProperties {
        FleetProperties::new(
            &FleetName::try_new(name).expect("fleet name"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("env"),
            Resources {
                vcpus: 8,
                memory: Bytes::gib(32),
                disk: Bytes::gib(200),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        )
    }

    fn two_fleet_catalog() -> FleetCatalog {
        FleetCatalog::try_new(vec![fleet_props("preferred"), fleet_props("fallback")])
            .expect("catalog")
    }

    fn register_worker(
        reg: &mut WorkerRegistry,
        fleet: &str,
        instance: &str,
        seed: u8,
        cpu_millicores: u64,
        mem_gib: u64,
    ) -> WorkerKey {
        reg.register(
            now(1),
            "0.3.9",
            false,
            WorkerRegistration {
                effective_max_inflight: None,
                protocol: gang_spi::WorkerProtocol::NativeV1,
                instance: Arc::new(InstanceId::try_new(instance).expect("instance")),
                fleet: FleetName::try_new(fleet).expect("fleet"),
                gang_version: "0.3.9".to_owned(),
                properties: BTreeMap::new(),
                capacity: ActionResources {
                    cpu_millicores,
                    memory: Bytes::gib(mem_gib),
                    disk: Bytes::gib(100),
                },
                ceilings: ActionResources {
                    cpu_millicores,
                    memory: Bytes::gib(mem_gib),
                    disk: Bytes::gib(100),
                },
                max_inflight: None,
                single_use: false,
                environment: None,
                uuid_bytes: [seed; 16],
            },
        )
        .expect("register worker")
    }

    fn admit_op(
        ops: &mut Operations,
        queue: &mut OperationQueue,
        name: &str,
        candidates: &[usize],
        priority: i32,
        cpu_millicores: u64,
        mem_gib: u64,
    ) -> OperationKey {
        admit_op_at(
            ops,
            queue,
            name,
            candidates,
            priority,
            cpu_millicores,
            mem_gib,
            1,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn admit_op_at(
        ops: &mut Operations,
        queue: &mut OperationQueue,
        name: &str,
        candidates: &[usize],
        priority: i32,
        cpu_millicores: u64,
        mem_gib: u64,
        at_secs: u64,
    ) -> OperationKey {
        let AdmitOutcome::Inserted { key, .. } = ops.admit(
            NewOperation {
                name: OperationName::try_new(name).expect("op name"),
                action_digest: Digest::from_bytes(name.as_bytes()),
                platform_key: canonical_platform_key([("ISA", "x86-64")]),
                skip_cache_lookup: false,
                do_not_cache: false,
                source: None,
                build: None,
                target: None,
                mnemonic: None,
                candidates: FleetSet::try_from_indices(candidates.iter().copied())
                    .expect("candidates"),
                priority,
                has_explicit_cpu_floor: false,
                reservation: ActionResources {
                    cpu_millicores,
                    memory: Bytes::gib(mem_gib),
                    disk: Bytes::gib(1),
                },
                learned_reservation: None,
                initial_watchers: 1,
            },
            now(at_secs),
            queue,
        ) else {
            panic!("expected insert");
        };
        key
    }

    struct TierStream {
        operations: Operations,
        queue: OperationQueue,
        workers: WorkerRegistry,
        running: Vec<PlacedAssignment>,
        serial: usize,
    }

    #[test]
    fn eligible_holder_without_credit_does_not_grant_speculation() {
        let catalog = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&catalog).unwrap();
        let worker = register_worker(&mut workers, "preferred", "pinned", 1, 8_000, 32);
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(catalog.len()).unwrap();
        let head = admit_op(
            &mut ops,
            &mut queue,
            "operations/holder",
            &[0],
            200,
            4_000,
            16,
        );
        let fill = admit_op(&mut ops, &mut queue, "operations/fill", &[0], 100, 1_000, 4);
        let holder = ops.get(head).unwrap();
        let entry = QueueKey::new(holder.priority, holder.seq, head);
        queue.hold_headroom(0, entry, worker);
        for _ in 0..qos::PriorityTier::Gate.dispatch_weight() {
            queue.record_dispatch(0, 200);
        }
        let now = now(2);
        queue.record_backfill_shadow(0, entry, now.tick + Duration::from_secs(8));
        assert!(!queue.allows_dispatch_on_fleet(0, 200));
        assert!(queue.allows_dispatch_on_fleet(0, 100));
        assert!(is_eligible(workers.get(worker).unwrap(), holder));
        let op = ops.get_mut(fill).unwrap();
        op.target = Some(gang_types::TargetLabel::try_new("//easy:cell").unwrap());
        op.mnemonic = Some(gang_types::Mnemonic::try_new("ShortBackfill").unwrap());
        let actions = gang_config::ActionsConfig::default();
        let mut durations = crate::ActionDurations::new(
            std::num::NonZeroUsize::new(8).unwrap(),
            actions.history_window,
        );
        for _ in 0..actions.headroom.min_backfill_samples.get() {
            durations.record("//easy:cell", "ShortBackfill", 100, now.wall);
        }
        let mut backfill = Backfill {
            now,
            budget: Duration::from_secs(30),
            attempts: &crate::Attempts::new(),
            durations: &mut durations,
            releases: &mut Vec::new(),
        };
        let blocked = Block::HeldBy {
            head: entry,
            worker,
        };
        assert_eq!(
            backfill.try_place(blocked, ops.get(fill).unwrap(), &ops, &mut queue, &workers),
            Err(blocked)
        );
    }

    impl TierStream {
        fn new(priorities: &[i32]) -> Self {
            Self::with_workers(priorities, 12)
        }

        fn with_workers(priorities: &[i32], worker_count: u8) -> Self {
            let catalog = two_fleet_catalog();
            let mut stream = Self {
                operations: Operations::new(),
                queue: OperationQueue::new(catalog.len()).expect("queue"),
                workers: WorkerRegistry::from_catalog(&catalog).expect("workers"),
                running: Vec::new(),
                serial: 0,
            };
            for seed in 1..=worker_count {
                let worker = register_worker(
                    &mut stream.workers,
                    "preferred",
                    &format!("worker-{seed}"),
                    seed,
                    1_000,
                    1,
                );
                let operation = stream.enqueue(200);
                let assignment = place_operation(
                    operation,
                    &mut stream.operations,
                    &mut stream.queue,
                    &mut stream.workers,
                )
                .expect("initial saturated slot");
                assert_eq!(assignment.worker, worker);
                stream.running.push(assignment);
            }
            for &priority in priorities {
                stream.enqueue(priority);
                stream.enqueue(priority);
            }
            let mut out = Vec::new();
            scan_queue_for_worker(
                stream.running[0].worker,
                256,
                &mut stream.operations,
                &mut stream.queue,
                &mut stream.workers,
                &mut out,
            );
            assert!(out.is_empty(), "fleet must start saturated");
            stream
        }

        fn enqueue_sized(&mut self, name: &str, priority: i32, millicores: u64) -> OperationKey {
            admit_op(
                &mut self.operations,
                &mut self.queue,
                &format!("operations/{name}"),
                &[0],
                priority,
                millicores,
                1,
            )
        }

        fn enqueue(&mut self, priority: i32) -> OperationKey {
            self.serial += 1;
            admit_op(
                &mut self.operations,
                &mut self.queue,
                &format!("operations/stream-{}", self.serial),
                &[0],
                priority,
                1_000,
                1,
            )
        }

        fn dispatch(&mut self, slot: usize) -> i32 {
            let previous = self.running[slot];
            self.workers
                .on_attempt_aborted(
                    previous.worker,
                    previous.reservation,
                    qos::classify(previous.priority),
                    previous.guaranteed,
                    previous.assign_seq,
                )
                .expect("complete occupied slot");
            assert!(
                self.operations
                    .complete(previous.operation, &mut self.queue)
            );
            let mut out = Vec::new();
            scan_queue_for_worker(
                previous.worker,
                256,
                &mut self.operations,
                &mut self.queue,
                &mut self.workers,
                &mut out,
            );
            assert_eq!(out.len(), 1, "every released slot must be reused");
            let assignment = out[0];
            self.running[slot] = assignment;
            self.enqueue(assignment.priority);
            assignment.priority
        }
    }

    fn assert_tier_shares(priorities: &[i32], expected: &[usize]) {
        let mut stream = TierStream::new(priorities);
        let period: usize = expected.iter().sum();
        let mut counts = vec![0; priorities.len()];
        let background_active = priorities.contains(&10);
        let mut background_wait = 0;
        for dispatch in 0..period * 100 {
            let priority = stream.dispatch(dispatch % 12);
            if dispatch == 0 {
                assert_eq!(priority, 200, "fresh fleet must dispatch Gate first");
            }
            let index = priorities
                .iter()
                .position(|&value| value == priority)
                .expect("tier");
            counts[index] += 1;
            if priority == 10 {
                background_wait = 0;
            } else if background_active {
                background_wait += 1;
                assert!(
                    background_wait < period,
                    "Background starved after {dispatch} dispatches"
                );
            }
        }
        let expected: Vec<_> = expected.iter().map(|count| count * 100).collect();
        assert_eq!(counts, expected, "steady saturated dispatch shares");
    }

    #[test]
    fn continuous_gate_stream_cannot_starve_queued_background() {
        assert_tier_shares(&[200, 10], &[10, 1]);
    }

    #[test]
    fn saturated_fleet_dispatches_gate_interactive_background_ten_three_one() {
        assert_tier_shares(&[200, 100, 10], &[10, 3, 1]);
    }

    #[test]
    fn absent_tiers_never_waste_dispatch_capacity() {
        assert_tier_shares(&[200, 100], &[10, 3]);
        assert_tier_shares(&[200], &[1]);
    }

    #[test]
    fn idle_background_never_accumulates_a_dispatch_burst() {
        let mut stream = TierStream::new(&[200]);
        for dispatch in 0..1_000 {
            assert_eq!(stream.dispatch(dispatch % 12), 200);
        }
        for _ in 0..100 {
            stream.enqueue(10);
        }
        let mut counts = [0, 0];
        let mut background_run = 0;
        let mut maximum_background_run = 0;
        for dispatch in 0..110 {
            let priority = stream.dispatch(dispatch % 12);
            counts[usize::from(priority == 10)] += 1;
            if priority == 10 {
                background_run += 1;
                maximum_background_run = maximum_background_run.max(background_run);
            } else {
                background_run = 0;
            }
        }
        assert_eq!(
            maximum_background_run, 1,
            "idle credit must not cause a burst"
        );
        assert_eq!(
            counts,
            [100, 10],
            "idle Background must resume its ordinary share"
        );
    }

    #[test]
    fn tier_fair_dispatch_preserves_priority_and_fifo_within_tiers() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("workers");
        let worker = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 16);
        let mut operations = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let mut keys = Vec::new();
        for (index, priority) in [10, 200, 10, 250, 50, 100].into_iter().enumerate() {
            keys.push(admit_op(
                &mut operations,
                &mut queue,
                &format!("operations/order-{index}"),
                &[0],
                priority,
                1_000,
                1,
            ));
        }
        let mut out = Vec::new();
        scan_queue_for_worker(
            worker,
            10,
            &mut operations,
            &mut queue,
            &mut workers,
            &mut out,
        );
        let actual: Vec<_> = out.iter().map(|assignment| assignment.operation).collect();
        assert_eq!(
            actual,
            [keys[3], keys[1], keys[5], keys[4], keys[0], keys[2]]
        );
        assert!(queue.is_empty());
        assert_eq!(queue.fleet_len(0), 0);
    }

    #[test]
    fn fleet_fair_scan_preserves_distributed_worker_selection() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("workers");
        let first = register_worker(&mut workers, "preferred", "first", 1, 2_000, 2);
        let second = register_worker(&mut workers, "preferred", "second", 2, 2_000, 2);
        let fallback = register_worker(&mut workers, "fallback", "fallback", 3, 2_000, 2);
        let mut operations = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        for index in 0..6 {
            admit_op(
                &mut operations,
                &mut queue,
                &format!("operations/spread-{index}"),
                &[0, 1],
                200,
                1_000,
                1,
            );
        }
        let mut out = Vec::new();
        scan_queue_for_fleet(0, 10, &mut operations, &mut queue, &mut workers, &mut out);
        let actual: Vec<_> = out.iter().map(|assignment| assignment.worker).collect();
        assert_eq!(actual, [first, second, first, second]);
        assert_eq!(
            workers.get(fallback).expect("fallback").inflight_attempts,
            0
        );
        assert_eq!(queue.len(), 2);
        scan_queue_for_fleet(1, 10, &mut operations, &mut queue, &mut workers, &mut out);
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|assignment| assignment.worker == fallback));
        assert!(queue.is_empty());
    }

    #[test]
    fn blocked_gate_retains_headroom_while_other_tiers_share_backfill() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("workers");
        let held = register_worker(&mut workers, "preferred", "held", 1, 8_000, 8);
        let backfill = register_worker(&mut workers, "preferred", "backfill", 2, 8_000, 8);
        let occupied = ActionResources {
            cpu_millicores: 4_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(1),
        };
        for worker in [held, backfill] {
            workers
                .commit_assignment(worker, occupied, qos::PriorityTier::Background, false)
                .expect("busy");
        }
        let mut operations = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let gate = admit_op(
            &mut operations,
            &mut queue,
            "operations/whole",
            &[0],
            200,
            8_000,
            8,
        );
        assert!(place_operation(gate, &mut operations, &mut queue, &mut workers).is_none());
        for priority in [100, 10] {
            for index in 0..4 {
                admit_op(
                    &mut operations,
                    &mut queue,
                    &format!("operations/fill-{priority}-{index}"),
                    &[0],
                    priority,
                    1_000,
                    1,
                );
            }
        }
        let mut out = Vec::new();
        scan_queue_for_worker(
            backfill,
            20,
            &mut operations,
            &mut queue,
            &mut workers,
            &mut out,
        );
        let priorities: Vec<_> = out.iter().map(|assignment| assignment.priority).collect();
        assert_eq!(priorities, [100, 100, 100, 10]);
        assert_eq!(workers.get(held).expect("held").ledger.reserved(), occupied);
        assert_eq!(queue.headroom(0).expect("hold").1, held);
        workers
            .on_attempt_aborted(held, occupied, qos::PriorityTier::Background, false, 0)
            .expect("drained");
        scan_queue_for_worker(
            held,
            20,
            &mut operations,
            &mut queue,
            &mut workers,
            &mut out,
        );
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].operation, gate,
            "backfill must preserve the whole-worker hold"
        );
    }

    struct HeldFleet {
        operations: Operations,
        queue: OperationQueue,
        workers: WorkerRegistry,
        held: WorkerKey,
        backfill: WorkerKey,
        occupied: ActionResources,
        gate: OperationKey,
    }

    impl HeldFleet {
        fn new() -> Self {
            Self::with_gate_memory(8)
        }

        fn with_gate_memory(memory_gib: u64) -> Self {
            Self::with_initial_head(200, memory_gib)
        }

        fn with_initial_head(priority: i32, memory_gib: u64) -> Self {
            let cat = two_fleet_catalog();
            let mut workers = WorkerRegistry::from_catalog(&cat).expect("workers");
            let held = register_worker(&mut workers, "preferred", "held", 1, 8_000, 8);
            let backfill = register_worker(&mut workers, "preferred", "backfill", 2, 8_000, 8);
            let occupied = ActionResources {
                cpu_millicores: 4_000,
                memory: Bytes::gib(4),
                disk: Bytes::gib(1),
            };
            for worker in [held, backfill] {
                workers
                    .commit_assignment(worker, occupied, qos::PriorityTier::Background, false)
                    .expect("busy");
            }
            let mut operations = Operations::new();
            let mut queue = OperationQueue::new(cat.len()).expect("queue");
            let gate = admit_op(
                &mut operations,
                &mut queue,
                "operations/whole",
                &[0],
                priority,
                8_000,
                memory_gib,
            );
            assert!(place_operation(gate, &mut operations, &mut queue, &mut workers).is_none());
            Self {
                operations,
                queue,
                workers,
                held,
                backfill,
                occupied,
                gate,
            }
        }

        fn enqueue(&mut self, name: &str, priority: i32, size: u64) -> OperationKey {
            admit_op(
                &mut self.operations,
                &mut self.queue,
                name,
                &[0],
                priority,
                size * 1_000,
                size,
            )
        }

        fn place(&mut self, key: OperationKey) -> Option<PlacedAssignment> {
            place_operation(
                key,
                &mut self.operations,
                &mut self.queue,
                &mut self.workers,
            )
        }

        fn scan_held(&mut self) -> Vec<PlacedAssignment> {
            let mut out = Vec::new();
            scan_queue_for_worker(
                self.held,
                20,
                &mut self.operations,
                &mut self.queue,
                &mut self.workers,
                &mut out,
            );
            out
        }

        fn complete(&mut self, assignment: PlacedAssignment) {
            self.workers
                .on_attempt_aborted(
                    assignment.worker,
                    assignment.reservation,
                    qos::classify(assignment.priority),
                    assignment.guaranteed,
                    assignment.assign_seq,
                )
                .expect("complete assignment");
            assert!(
                self.operations
                    .complete(assignment.operation, &mut self.queue)
            );
        }

        fn backfill_round(&mut self, round: usize) {
            let small = self.enqueue(&format!("operations/backfill-{round}"), 200, 4);
            let assignment = self.place(small).expect("Gate backfill");
            assert_eq!(assignment.worker, self.backfill);
            assert!(
                self.scan_held().is_empty(),
                "established hold must survive round {round}"
            );
            assert_eq!(
                self.workers.get(self.held).expect("held").ledger.reserved(),
                self.occupied
            );
            assert_eq!(self.queue.headroom(0).expect("hold").0.key, self.gate);
            self.complete(assignment);
        }

        fn drain_holder(&mut self) -> PlacedAssignment {
            self.workers
                .on_attempt_aborted(
                    self.held,
                    self.occupied,
                    qos::PriorityTier::Background,
                    false,
                    0,
                )
                .expect("drained");
            let out = self.scan_held();
            assert_eq!(out.len(), 1, "draining must leave room for the held Gate");
            assert_eq!(
                out[0].operation, self.gate,
                "established holder must dispatch"
            );
            assert_eq!(out[0].worker, self.held);
            out[0]
        }
    }

    #[test]
    fn held_gate_worker_refuses_protected_interactive_refill() {
        let mut fleet = HeldFleet::new();
        let refill = fleet.enqueue("operations/protected-refill", 100, 4);
        fleet
            .operations
            .get_mut(refill)
            .expect("refill")
            .has_explicit_cpu_floor = true;
        let assignment = fleet.place(refill).expect("refill on the unheld worker");
        assert!(assignment.guaranteed);
        assert_eq!(assignment.worker, fleet.backfill);
        fleet.drain_holder();
    }

    #[test]
    fn headroom_survives_transient_disk_hold() {
        let mut fleet = HeldFleet::new();
        assert!(fleet.workers.set_disk_hold(fleet.held));
        assert!(fleet.scan_held().is_empty());
        assert_eq!(
            fleet
                .queue
                .headroom(0)
                .map(|(head, worker)| (head.key, worker)),
            Some((fleet.gate, fleet.held)),
            "a keepalive-cleared disk hold must not move the pinned head"
        );
        assert_eq!(
            fleet.workers.on_keepalive(fleet.held, now(1), None, None),
            Some(true)
        );
        fleet.drain_holder();
    }

    #[test]
    fn worker_scan_prefers_eligible_unheld_worker_for_gate_backfill() {
        let mut fleet = HeldFleet::with_initial_head(100, 8);
        let gate = fleet.enqueue("operations/small-gate", 200, 4);
        let out = fleet.scan_held();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].operation, gate);
        assert_eq!(out[0].worker, fleet.backfill);
    }

    #[test]
    fn ready_held_head_waits_for_new_tier_credit() {
        let mut fleet = HeldFleet::new();
        let background = fleet.enqueue("operations/background-turn", 10, 4);
        for _ in 0..qos::PriorityTier::Gate.dispatch_weight() {
            fleet.queue.record_dispatch(0, 200);
        }
        fleet
            .workers
            .on_attempt_aborted(
                fleet.held,
                fleet.occupied,
                qos::PriorityTier::Background,
                false,
                0,
            )
            .expect("drained");
        let out = fleet.scan_held();
        let order: Vec<_> = out.iter().map(|assignment| assignment.operation).collect();
        assert_eq!(
            order,
            [background, fleet.gate],
            "a worker scan cannot spend the background turn"
        );
        assert_eq!(out[0].worker, fleet.backfill);
    }

    #[test]
    fn ready_held_head_can_use_its_fallback_turn_when_credited_work_cannot_fit() {
        let mut fleet = HeldFleet::new();
        fleet.enqueue("operations/blocked-background", 10, 8);
        for round in 0..10 {
            fleet.backfill_round(round);
        }
        fleet.drain_holder();
    }

    #[test]
    fn eager_gate_uses_its_tier_slot_without_holding_every_worker() {
        let mut fleet = HeldFleet::with_initial_head(100, 8);
        assert_eq!(
            fleet.queue.headroom(0).expect("interactive hold").0.key,
            fleet.gate
        );
        let gate = fleet.enqueue("operations/gate-at-cap", 200, 8);
        assert!(fleet.place(gate).is_none());
        let holds: Vec<_> = fleet.queue.headrooms(0).collect();
        assert_eq!(holds.len(), 1, "the two-worker fleet leaves one unheld");
        assert_eq!(
            holds[0].0.key, gate,
            "the interactive hold cannot suppress Gate"
        );
        assert_eq!(
            fleet.queue.take_headroom_events()[qos::PriorityTier::Interactive.dispatch_index()]
                .displaced,
            1
        );
    }

    #[test]
    fn aging_skips_an_infeasible_tier_head_without_holding_the_whole_fleet() {
        let mut fleet = HeldFleet::new();
        let third = register_worker(&mut fleet.workers, "preferred", "third", 3, 8_000, 8);
        fleet
            .workers
            .commit_assignment(third, fleet.occupied, qos::PriorityTier::Background, false)
            .expect("busy");
        fleet.enqueue("operations/impossible-interactive", 155, 16);
        let interactive = fleet.enqueue("operations/feasible-interactive", 100, 8);
        fleet.enqueue("operations/whole-background", 10, 8);
        fleet.queue.advance_headroom(now(31).tick);
        assert!(fleet.scan_held().is_empty());
        let holds: Vec<_> = fleet.queue.headrooms(0).collect();
        assert_eq!(holds.len(), 2, "headroom must leave one worker for refill");
        assert!(
            holds.iter().any(|(head, _)| head.key == interactive),
            "age the first feasible entry"
        );
    }

    #[test]
    fn aged_gate_backlog_does_not_chain_holds_past_its_dispatch_share() {
        let mut stream = TierStream::with_workers(&[200], 1);
        for (priority, count) in [(200, 16), (100, 3), (10, 1)] {
            for _ in 0..count {
                stream.enqueue(priority);
            }
        }
        stream.queue.advance_headroom(now(31).tick);
        let dispatches: Vec<_> = (0..14).map(|_| stream.dispatch(0)).collect();
        assert_eq!(&dispatches[..10], &[200; 10]);
        assert_eq!(&dispatches[10..], &[100, 100, 100, 10]);
    }

    #[test]
    fn singleton_aged_gate_hold_yields_to_newly_queued_background_credit() {
        let mut stream = TierStream::with_workers(&[200], 1);
        stream
            .workers
            .get_mut(stream.running[0].worker)
            .expect("singleton worker")
            .max_inflight = Some(NonZeroU32::MIN);
        let interactive = stream.enqueue(100);
        stream.queue.advance_headroom(now(31).tick);
        for _ in 0..10 {
            assert_eq!(stream.dispatch(0), 200);
        }
        assert!(stream.operations.complete(interactive, &mut stream.queue));

        let gate_refill = stream.enqueue(200);
        assert!(
            place_operation(
                gate_refill,
                &mut stream.operations,
                &mut stream.queue,
                &mut stream.workers
            )
            .is_none()
        );
        let (holder, worker) = stream
            .queue
            .headroom(0)
            .expect("aged Gate reclaims its hold while other tiers are empty");
        assert_eq!(holder.tier(), qos::PriorityTier::Gate);
        assert_eq!(worker, stream.running[0].worker);

        stream.enqueue(10);
        assert_eq!(
            stream.dispatch(0),
            10,
            "an uncredited Gate hold must not spend the newly queued Background turn"
        );
        stream.enqueue(100);
        let mut waited = 0;
        for _ in 0..42 {
            if stream.dispatch(0) == 10 {
                waited = 0;
            } else {
                waited += 1;
            }
            assert!(
                waited <= 13,
                "Background waits for no more than 13 assignments"
            );
        }
    }

    #[test]
    fn gate_headroom_survives_a_full_backfill_credit_round() {
        let mut fleet = HeldFleet::new();
        for priority in [150, 100, 10] {
            let size = if priority == 150 { 8 } else { 4 };
            fleet.enqueue(&format!("operations/lower-{priority}"), priority, size);
        }
        for round in 0..12 {
            fleet.backfill_round(round);
        }
        fleet
            .workers
            .on_attempt_aborted(
                fleet.held,
                fleet.occupied,
                qos::PriorityTier::Background,
                false,
                0,
            )
            .expect("drained");
        let priorities: Vec<_> = fleet
            .scan_held()
            .iter()
            .map(|assignment| assignment.priority)
            .collect();
        assert_eq!(
            priorities,
            [100, 200],
            "Interactive takes the remaining unheld capacity before the ready holder dispatches"
        );
    }

    #[test]
    fn successive_whole_worker_holds_follow_fair_tier_order() {
        assert_successor_yields(false);
    }

    #[test]
    fn queued_whole_worker_successor_yields_to_fair_tiers() {
        assert_successor_yields(true);
    }

    fn assert_successor_yields(queued_successor: bool) {
        let mut fleet = HeldFleet::new();
        for priority in [100, 10] {
            fleet.enqueue(&format!("operations/lower-{priority}"), priority, 4);
        }
        for round in 0..9 {
            fleet.backfill_round(round);
        }
        let mut successor = None;
        if queued_successor {
            let next = fleet.enqueue("operations/next", 200, 8);
            assert!(fleet.place(next).is_none());
            successor = Some(next);
        }
        let assignment = fleet.drain_holder();
        let next = successor.unwrap_or_else(|| fleet.enqueue("operations/next", 200, 8));
        assert!(fleet.place(next).is_none());
        fleet.complete(assignment);
        let priorities: Vec<_> = fleet
            .scan_held()
            .iter()
            .map(|assignment| assignment.priority)
            .collect();
        assert_eq!(
            priorities,
            [100, 10],
            "a successor hold must yield after Gate exhausts its credit (queued={queued_successor})"
        );
    }

    #[test]
    fn infeasible_gate_head_does_not_starve_feasible_drain_holder() {
        let mut fleet = HeldFleet::with_gate_memory(16);
        let feasible = fleet.enqueue("operations/feasible", 200, 8);
        for round in 0..12 {
            fleet.enqueue(&format!("operations/backfill-{round}"), 100, 1);
            assert!(
                fleet.scan_held().is_empty(),
                "small arrivals must leave the feasible Gate's worker draining"
            );
            let (head, worker) = fleet
                .queue
                .headroom(0)
                .expect("feasible action must hold a worker");
            assert_eq!(head.key, feasible);
            assert_eq!(worker, fleet.held);
            assert_eq!(
                fleet.workers.get(worker).expect("held").ledger.reserved(),
                fleet.occupied
            );
        }
        fleet
            .workers
            .on_attempt_aborted(
                fleet.held,
                fleet.occupied,
                qos::PriorityTier::Background,
                false,
                0,
            )
            .expect("drained");
        let out = fleet.scan_held();
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].operation, feasible,
            "the first feasible Gate must run after draining"
        );
        assert_eq!(
            fleet.operations.get(fleet.gate).expect("oversized").stage,
            OperationStage::Queued
        );
    }

    fn assert_blocked_tiers_yield_across_scans(fleet_scan: bool) {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("workers");
        let worker = register_worker(&mut workers, "preferred", "worker", 1, 1_000, 1);
        let mut operations = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        for priority in [200, 100] {
            for index in 0..4 {
                admit_op(
                    &mut operations,
                    &mut queue,
                    &format!("operations/blocked-{priority}-{index}"),
                    &[0],
                    priority,
                    2_000,
                    1,
                );
            }
        }
        let backgrounds: Vec<_> = (0..4)
            .map(|round| {
                admit_op(
                    &mut operations,
                    &mut queue,
                    &format!("operations/background-{round}"),
                    &[0],
                    10,
                    1_000,
                    1,
                )
            })
            .collect();
        for (round, background) in backgrounds.into_iter().enumerate() {
            let mut out = Vec::new();
            for scan in 0..3 {
                if fleet_scan {
                    scan_queue_for_fleet(0, 2, &mut operations, &mut queue, &mut workers, &mut out);
                } else {
                    scan_queue_for_worker(
                        worker,
                        2,
                        &mut operations,
                        &mut queue,
                        &mut workers,
                        &mut out,
                    );
                }
                if round == 0 && scan < 2 && !fleet_scan {
                    assert!(
                        out.is_empty(),
                        "each blocked prefix must exhaust its scan budget"
                    );
                }
                if !out.is_empty() {
                    break;
                }
            }
            assert_eq!(
                out.len(),
                1,
                "blocked tiers must yield within three scans, round {round}"
            );
            assert_eq!(out[0].operation, background);
            assert_eq!(out[0].worker, worker);
            assert_eq!(
                queue.len(),
                8 + (3 - round),
                "blocked prefixes and remaining Background ops must persist across rounds"
            );
            workers
                .on_attempt_aborted(
                    worker,
                    out[0].reservation,
                    qos::classify(out[0].priority),
                    out[0].guaranteed,
                    out[0].assign_seq,
                )
                .expect("release Background");
            assert!(operations.complete(background, &mut queue));
        }
    }

    #[test]
    fn worker_scan_yields_persistent_blocked_tiers_with_unchanged_budget() {
        assert_blocked_tiers_yield_across_scans(false);
    }

    #[test]
    fn fleet_scan_yields_persistent_blocked_tiers_with_unchanged_budget() {
        assert_blocked_tiers_yield_across_scans(true);
    }

    #[test]
    fn fleet_scan_places_behind_oversized_gate_ops_on_the_preferred_fleet() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("workers");
        let preferred = register_worker(&mut workers, "preferred", "w-pref", 1, 1_000, 1);
        let _fallback = register_worker(&mut workers, "fallback", "w-fall", 1, 1_000, 1);
        let mut operations = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        for index in 0..2 {
            admit_op(
                &mut operations,
                &mut queue,
                &format!("operations/oversized-{index}"),
                &[0],
                200,
                2_000,
                1,
            );
        }
        let background = admit_op(
            &mut operations,
            &mut queue,
            "operations/background",
            &[0, 1],
            10,
            1_000,
            1,
        );
        let mut out = Vec::new();
        scan_queue_for_fleet(0, 2, &mut operations, &mut queue, &mut workers, &mut out);
        assert_eq!(
            out.len(),
            1,
            "fleet 0's head segment exhausts its budget on oversized Gate ops, and its resume segment places the background action"
        );
        assert_eq!(out[0].operation, background);
        assert_eq!(out[0].segment, ScanSegment::Resume);
        assert_eq!(
            out[0].worker, preferred,
            "the preferred fleet's idle capacity is used before the fallback fleet's"
        );
    }

    #[test]
    fn headroom_discovery_is_bounded_by_scan_limit() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("workers");
        let worker = register_worker(&mut workers, "preferred", "w0", 2, 8, 8);
        let mut operations = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let occupier = admit_op(
            &mut operations,
            &mut queue,
            "operations/occupier",
            &[0],
            200,
            4,
            4,
        );
        assert!(place_operation(occupier, &mut operations, &mut queue, &mut workers).is_some());
        for index in 0..20 {
            admit_op(
                &mut operations,
                &mut queue,
                &format!("operations/oversized-{index}"),
                &[0],
                200,
                16,
                16,
            );
        }
        let interactive = admit_op(
            &mut operations,
            &mut queue,
            "operations/interactive-whole",
            &[0],
            100,
            8,
            8,
        );
        let mut out = Vec::new();
        scan_queue_for_worker(
            worker,
            2,
            &mut operations,
            &mut queue,
            &mut workers,
            &mut out,
        );
        assert!(out.is_empty());
        assert!(
            queue.headroom(0).is_none(),
            "scan 1 stops after two oversized Gate entries without walking the full prefix"
        );
        scan_queue_for_worker(
            worker,
            2,
            &mut operations,
            &mut queue,
            &mut workers,
            &mut out,
        );
        assert!(out.is_empty());
        let (head, reserved_worker) = queue
            .headroom(0)
            .expect("scan 2 yields into Interactive and installs its drain hold");
        assert_eq!(head.key, interactive);
        assert_eq!(reserved_worker, worker);
        let late_gate = admit_op(
            &mut operations,
            &mut queue,
            "operations/late-gate",
            &[0],
            200,
            8,
            8,
        );
        assert!(place_operation(late_gate, &mut operations, &mut queue, &mut workers).is_none());
        assert_eq!(
            queue.headroom(0).expect("hold preserved").0.key,
            interactive,
            "direct admission behind oversized prefix must stay O(1) and not steal the hold"
        );
    }

    /// Two workers with 1,500 m free each, `blocked` interactive actions that fit neither, and a
    /// small action queued behind them.
    fn blocked_prefix(blocked: usize) -> (TierStream, Vec<OperationKey>, OperationKey) {
        let catalog = two_fleet_catalog();
        let mut stream = TierStream {
            operations: Operations::new(),
            queue: OperationQueue::new(catalog.len()).expect("queue"),
            workers: WorkerRegistry::from_catalog(&catalog).expect("workers"),
            running: Vec::new(),
            serial: 0,
        };
        for seed in 1..=2 {
            register_worker(
                &mut stream.workers,
                "preferred",
                &format!("open-{seed}"),
                seed,
                4_000,
                32,
            );
            let occupier = stream.enqueue_sized(&format!("occupier-{seed}"), 100, 2_500);
            assert!(
                place_operation(
                    occupier,
                    &mut stream.operations,
                    &mut stream.queue,
                    &mut stream.workers
                )
                .is_some()
            );
        }
        let blocked = (0..blocked)
            .map(|index| stream.enqueue_sized(&format!("blocked-{index}"), 100, 3_000))
            .collect();
        let small = stream.enqueue_sized("small", 100, 1_000);
        (stream, blocked, small)
    }

    fn fleet_scan(stream: &mut TierStream, limit: usize) -> Vec<PlacedAssignment> {
        let mut out = Vec::new();
        scan_queue_for_fleet(
            0,
            limit,
            &mut stream.operations,
            &mut stream.queue,
            &mut stream.workers,
            &mut out,
        );
        out
    }

    #[test]
    fn placeable_work_behind_a_blocked_prefix_is_reached_within_bounded_scans() {
        let (mut stream, _, small) = blocked_prefix(6);
        let mut scans = 0;
        let mut placed = Vec::new();
        while placed.is_empty() && scans < 8 {
            scans += 1;
            placed = fleet_scan(&mut stream, 2);
        }
        assert_eq!(
            placed.first().map(|assignment| assignment.operation),
            Some(small),
            "six blocked heads and a scan budget of two must not hide placeable work for ever"
        );
        assert_eq!(placed[0].segment, ScanSegment::Resume);
        assert!(scans <= 3, "placeable work was reached after {scans} scans");
    }

    #[test]
    fn the_resume_segment_only_gets_capacity_the_head_segment_could_not_use() {
        let catalog = two_fleet_catalog();
        let mut stream = TierStream {
            operations: Operations::new(),
            queue: OperationQueue::new(catalog.len()).expect("queue"),
            workers: WorkerRegistry::from_catalog(&catalog).expect("workers"),
            running: Vec::new(),
            serial: 0,
        };
        register_worker(&mut stream.workers, "preferred", "only", 1, 4_000, 32);
        let occupier = stream.enqueue_sized("occupier", 100, 2_500);
        assert!(
            place_operation(
                occupier,
                &mut stream.operations,
                &mut stream.queue,
                &mut stream.workers
            )
            .is_some()
        );
        // 1,500 m are free: room for one 1,000 m action, with two candidates for it.
        let older = stream.enqueue_sized("older-fit", 100, 1_000);
        for index in 0..3 {
            stream.enqueue_sized(&format!("blocked-{index}"), 100, 3_000);
        }
        let deeper = stream.enqueue_sized("deeper-fit", 100, 1_000);

        let placed = fleet_scan(&mut stream, 2);

        assert_eq!(
            placed
                .iter()
                .map(|assignment| assignment.operation)
                .collect::<Vec<_>>(),
            [older],
            "the older action that fits takes the room; the deeper one reachable by the resume \
             segment must not"
        );
        assert!(
            stream
                .operations
                .get(deeper)
                .is_some_and(|op| op.stage == OperationStage::Queued)
        );
    }

    fn hold_candidate_behind_unplaceable_heads() -> (TierStream, OperationKey) {
        let catalog = two_fleet_catalog();
        let mut stream = TierStream {
            operations: Operations::new(),
            queue: OperationQueue::new(catalog.len()).expect("queue"),
            workers: WorkerRegistry::from_catalog(&catalog).expect("workers"),
            running: Vec::new(),
            serial: 0,
        };
        register_worker(&mut stream.workers, "preferred", "only", 1, 4_000, 32);
        let occupier = stream.enqueue_sized("occupier", 100, 2_500);
        assert!(
            place_operation(
                occupier,
                &mut stream.operations,
                &mut stream.queue,
                &mut stream.workers
            )
            .is_some()
        );
        // Two actions no worker could ever run, then one that fits an empty worker and so could
        // be held for.
        for index in 0..2 {
            stream.enqueue_sized(&format!("never-fits-{index}"), 100, 10_000);
        }
        let candidate = stream.enqueue_sized("would-hold", 100, 3_000);
        (stream, candidate)
    }

    #[test]
    fn the_resume_segment_never_installs_a_headroom_hold() {
        let (mut stream, candidate) = hold_candidate_behind_unplaceable_heads();

        assert!(fleet_scan(&mut stream, 2).is_empty());

        assert!(
            stream
                .operations
                .get(candidate)
                .is_some_and(|op| stream.queue.pending_block(op).is_some()),
            "the resume segment inspected the action behind the head's budget"
        );
        assert!(
            stream.queue.headroom(0).is_none(),
            "only the head segment may pick the first feasible blocked action of a tier for a hold"
        );

        let (mut control, candidate) = hold_candidate_behind_unplaceable_heads();
        assert!(fleet_scan(&mut control, 8).is_empty());
        assert_eq!(
            control.queue.headroom(0).map(|(head, _)| head.key),
            Some(candidate),
            "the same action is held for when the head segment reaches it"
        );
    }

    #[test]
    fn head_entries_keep_their_pending_reason_across_scans() {
        let (mut stream, blocked, _) = blocked_prefix(6);
        let reason = |stream: &TierStream, key: OperationKey| {
            stream
                .operations
                .get(key)
                .and_then(|op| stream.queue.pending_block(op))
        };

        fleet_scan(&mut stream, 2);
        let first = [reason(&stream, blocked[0]), reason(&stream, blocked[1])];
        fleet_scan(&mut stream, 2);
        let second = [reason(&stream, blocked[0]), reason(&stream, blocked[1])];

        assert_eq!(first, second, "the head is inspected by every scan");
        assert!(
            first
                .iter()
                .all(|reason| !matches!(reason, Some(Block::BeyondScanLimit) | None)),
            "head entries carry the reason they were last blocked for, not beyond_scan_limit: {first:?}"
        );
        assert_eq!(
            reason(&stream, blocked[2]),
            Some(Block::BeyondScanLimit),
            "an entry that neither segment inspected this scan is beyond the scan limit"
        );
    }

    #[test]
    fn worker_scans_leave_the_fleet_cursor_alone() {
        let (mut stream, _, small) = blocked_prefix(6);
        fleet_scan(&mut stream, 2);
        let cursor = stream.queue.scan_cursor(0);
        assert!(cursor.iter().any(Option::is_some));

        let worker = stream.workers.fleet_workers(0)[0];
        let mut out = Vec::new();
        for _ in 0..3 {
            scan_queue_for_worker(
                worker,
                2,
                &mut stream.operations,
                &mut stream.queue,
                &mut stream.workers,
                &mut out,
            );
        }

        assert_eq!(stream.queue.scan_cursor(0), cursor);
        assert!(
            stream
                .operations
                .get(small)
                .is_some_and(|op| op.stage == OperationStage::Queued),
            "a worker scan has no resume segment, so it cannot reach the small action"
        );
    }

    #[test]
    fn pending_snapshot_reports_the_oldest_entry_by_tier_and_reason() {
        let (mut stream, _, _) = blocked_prefix(0);
        let mut aged = Vec::new();
        for (index, at) in [(0, 30), (1, 1), (2, 10)] {
            aged.push((
                admit_op_at(
                    &mut stream.operations,
                    &mut stream.queue,
                    &format!("operations/aged-{index}"),
                    &[0],
                    100,
                    3_000,
                    1,
                    at,
                ),
                at,
            ));
        }
        fleet_scan(&mut stream, 8);

        let snapshot = stream.queue.pending_snapshot(&stream.operations);

        let mut expected: std::collections::BTreeMap<&str, (u64, u64)> = BTreeMap::new();
        for (key, at) in &aged {
            let op = stream.operations.get(*key).expect("queued");
            let block = stream.queue.pending_block(op).expect("blocked by the scan");
            let entry = expected
                .entry(Block::LABELS[block.index()])
                .or_insert((0, *at));
            *entry = (entry.0 + 1, entry.1.min(*at));
        }
        let observed: std::collections::BTreeMap<&str, (u64, Option<Tick>)> = snapshot
            .iter()
            .filter(|(_, _, count, _)| *count > 0)
            .inspect(|(tier, ..)| assert_eq!(tier.as_str(), "interactive"))
            .map(|(_, reason, count, oldest)| (reason, (count, oldest)))
            .collect();
        assert_eq!(
            observed,
            expected
                .into_iter()
                .map(|(reason, (count, at))| (reason, (count, Some(now(at).tick))))
                .collect::<std::collections::BTreeMap<_, _>>(),
            "per tier and reason: how many are queued and when the oldest of them was admitted"
        );
        assert!(
            observed.values().any(|(count, _)| *count > 0),
            "the scan blocked the aged actions"
        );
    }

    #[test]
    fn more_urgent_arrival_is_inspected_by_the_next_scan() {
        let (mut stream, _, _) = blocked_prefix(6);
        assert!(fleet_scan(&mut stream, 2).is_empty());
        let urgent = stream.enqueue_sized("urgent", 150, 1_000);

        let placed = fleet_scan(&mut stream, 2);

        assert_eq!(
            placed.first().map(|assignment| assignment.operation),
            Some(urgent),
            "an entry ahead of the cursor is inspected by the next scan"
        );
    }

    #[test]
    fn dispatch_scan_limit_counts_blocked_entries_across_tiers() {
        let mut stream = TierStream::new(&[200]);
        for index in 0..2 {
            admit_op(
                &mut stream.operations,
                &mut stream.queue,
                &format!("operations/oversized-{index}"),
                &[0],
                100,
                2_000,
                1,
            );
        }
        for dispatch in 0..10 {
            assert_eq!(stream.dispatch(dispatch % 12), 200);
        }
        let background = stream.enqueue(10);
        let previous = stream.running[0];
        stream
            .workers
            .on_attempt_aborted(
                previous.worker,
                previous.reservation,
                qos::classify(previous.priority),
                previous.guaranteed,
                previous.assign_seq,
            )
            .expect("release");
        let mut out = Vec::new();
        scan_queue_for_worker(
            previous.worker,
            2,
            &mut stream.operations,
            &mut stream.queue,
            &mut stream.workers,
            &mut out,
        );
        assert!(
            out.is_empty(),
            "two blocked Interactive entries exhaust the scan budget"
        );
        scan_queue_for_worker(
            previous.worker,
            2,
            &mut stream.operations,
            &mut stream.queue,
            &mut stream.workers,
            &mut out,
        );
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].operation, background,
            "blocked tiers must not prevent backfill"
        );
    }

    #[test]
    fn quiet_worker_reclaims_cpu_without_explicit_floor() {
        for priority in [100, 200] {
            assert_quiet_worker_reclaims_cpu(priority);
        }
    }

    fn assert_quiet_worker_reclaims_cpu(priority: i32) {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let worker = register_worker(&mut workers, "preferred", "quiet", 1, 8_000, 32);
        let mut ops = Operations::default();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let existing = admit_op(
            &mut ops,
            &mut queue,
            "operations/existing",
            &[0],
            priority,
            7_000,
            1,
        );
        let initial = place_operation(existing, &mut ops, &mut queue, &mut workers)
            .expect("initial reservation");
        assert!(!initial.guaranteed);
        let quiet = workers.get_mut(worker).expect("worker");
        let observed_assign_seq = quiet.last_assigned_seq;
        quiet.accept_load(crate::workers::WorkerLoadSnapshot {
            non_guaranteed_observed_cpu_millicores: 2_000,
            observed_cpu_millicores: 2_000,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 4_800,
            sample_seq: 1,
            observed_assign_seq,
            higher_tier_cpu: None,
        });
        assert_eq!(quiet.ledger.free().cpu_millicores, 1_000);
        assert_eq!(
            quiet.effective_cpu_free(qos::PriorityTier::Background),
            4_800
        );
        let key = admit_op(
            &mut ops,
            &mut queue,
            "operations/reclaim",
            &[0],
            priority,
            2_000,
            1,
        );
        assert!(is_eligible(
            workers.get(worker).expect("worker"),
            ops.get(key).expect("operation")
        ));
        let placed = place_operation(key, &mut ops, &mut queue, &mut workers).expect("reclaimed");
        assert!(!placed.guaranteed);
        let entry = workers.get(worker).expect("worker");
        assert_eq!(entry.guaranteed_cpu_millicores(), 0);
        assert_eq!(entry.gate_running, if priority == 200 { 2 } else { 0 });
        assert_eq!(
            workers
                .get(worker)
                .expect("worker")
                .ledger
                .reserved()
                .cpu_millicores,
            9_000
        );
        let next = admit_op(
            &mut ops,
            &mut queue,
            "operations/next",
            &[0],
            priority,
            3_000,
            1,
        );
        assert!(!is_eligible(
            workers.get(worker).expect("worker"),
            ops.get(next).expect("operation")
        ));
    }

    #[test]
    fn gate_reclamation_stops_on_saturation_or_pressure_hold() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let worker = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let existing = admit_op(
            &mut ops,
            &mut queue,
            "operations/existing",
            &[0],
            200,
            8_000,
            1,
        );
        let placed = place_operation(existing, &mut ops, &mut queue, &mut workers).expect("placed");
        let next = admit_op(&mut ops, &mut queue, "operations/next", &[0], 200, 1_000, 1);
        let sample = crate::workers::WorkerLoadSnapshot {
            observed_cpu_millicores: 2_000,
            non_guaranteed_observed_cpu_millicores: 2_000,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 4_800,
            sample_seq: 1,
            observed_assign_seq: placed.assign_seq,
            higher_tier_cpu: None,
        };
        workers.get_mut(worker).expect("worker").accept_load(sample);
        assert!(is_eligible(
            workers.get(worker).expect("worker"),
            ops.get(next).expect("op")
        ));
        for (cpu_saturated, pressure_hold) in [(true, false), (false, true)] {
            let entry = workers.get_mut(worker).expect("worker");
            entry.live_load = Some(crate::workers::WorkerLoadSnapshot {
                cpu_saturated,
                ..sample
            });
            entry.cpu_pressure_hold = pressure_hold.then_some(qos::PriorityTier::Gate);
            assert_eq!(entry.effective_cpu_free(qos::PriorityTier::Background), 0);
            assert!(!is_eligible(entry, ops.get(next).expect("op")));
            assert!(place_operation(next, &mut ops, &mut queue, &mut workers).is_none());
            let mut assigned = Vec::new();
            scan_queue_for_worker(
                worker,
                10,
                &mut ops,
                &mut queue,
                &mut workers,
                &mut assigned,
            );
            assert!(assigned.is_empty());
        }
    }

    #[test]
    fn gate_reclamation_respects_reservation_ratio() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        workers.set_cpu_tuning(gang_config::CpuTuning {
            max_reclaimed_cpu_ratio: NonZeroU32::MIN.saturating_add(1),
            ..gang_config::CpuTuning::default()
        });
        let worker = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        for (index, cpu, remaining) in [(0, 7_000, 6_800), (1, 6_000, 3_000), (2, 3_000, 0)] {
            let name = format!("operations/gate-{index}");
            let key = admit_op(&mut ops, &mut queue, &name, &[0], 200, cpu, 1);
            let placed = place_operation(key, &mut ops, &mut queue, &mut workers).expect("placed");
            assert!(!placed.guaranteed);
            let entry = workers.get_mut(worker).expect("worker");
            entry.accept_load(crate::workers::WorkerLoadSnapshot {
                observed_cpu_millicores: 0,
                non_guaranteed_observed_cpu_millicores: 0,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 6_800,
                sample_seq: index + 1,
                observed_assign_seq: placed.assign_seq,
                higher_tier_cpu: None,
            });
            assert_eq!(
                entry.effective_cpu_free(qos::PriorityTier::Background),
                remaining
            );
        }
        let next = admit_op(&mut ops, &mut queue, "operations/next", &[0], 200, 1, 1);
        assert!(place_operation(next, &mut ops, &mut queue, &mut workers).is_none());
        assert_eq!(
            workers
                .get(worker)
                .expect("worker")
                .ledger
                .reserved()
                .cpu_millicores,
            16_000
        );
    }

    #[test]
    fn gate_without_cpu_floor_preserves_dispatch_weight_and_worker_ranking() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let first = register_worker(&mut workers, "preferred", "a", 1, 8_000, 32);
        let second = register_worker(&mut workers, "preferred", "b", 2, 8_000, 32);
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let seed = admit_op(&mut ops, &mut queue, "operations/seed", &[0], 200, 1_000, 1);
        let placed = place_operation(seed, &mut ops, &mut queue, &mut workers).expect("placed");
        assert_eq!(placed.worker, first);
        assert_eq!(placed.cpu_weight, gang_types::CpuWeight::GATE);
        assert!(!placed.guaranteed);
        workers
            .commit_assignment(
                second,
                placed.reservation,
                qos::PriorityTier::Background,
                false,
            )
            .expect("normal");
        assert!(
            compare_workers(
                workers.get(second).expect("second"),
                workers.get(first).expect("first")
            )
            .is_lt()
        );
        let normal = admit_op(
            &mut ops,
            &mut queue,
            "operations/normal",
            &[0],
            100,
            1_000,
            1,
        );
        let gate = admit_op(&mut ops, &mut queue, "operations/gate", &[0], 200, 1_000, 1);
        let background = admit_op(
            &mut ops,
            &mut queue,
            "operations/background",
            &[0],
            0,
            1_000,
            1,
        );
        let mut assigned = Vec::new();
        scan_queue_for_worker(
            second,
            10,
            &mut ops,
            &mut queue,
            &mut workers,
            &mut assigned,
        );
        assert_eq!(
            assigned
                .iter()
                .map(|assignment| assignment.operation)
                .collect::<Vec<_>>(),
            [gate, normal, background]
        );
        assert_eq!(assigned[0].cpu_weight, gang_types::CpuWeight::GATE);
        assert!(!assigned[0].guaranteed);
        let entry = workers.get(second).expect("second");
        assert_eq!(entry.gate_running, 1);
        assert_eq!(entry.guaranteed_cpu_millicores(), 0);
    }

    #[test]
    fn delayed_and_duplicate_load_samples_do_not_forget_dispatches() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let key = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let reservation = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        let sample = crate::workers::WorkerLoadSnapshot {
            non_guaranteed_observed_cpu_millicores: 0,
            observed_cpu_millicores: 0,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 6_800,
            sample_seq: 1,
            observed_assign_seq: 0,
            higher_tier_cpu: None,
        };
        workers.get_mut(key).expect("worker").accept_load(sample);
        workers
            .commit_assignment(key, reservation, qos::PriorityTier::Background, false)
            .expect("assignment");
        let worker = workers.get_mut(key).expect("worker");
        let assign_seq = worker.last_assigned_seq;
        worker.accept_load(crate::workers::WorkerLoadSnapshot {
            sample_seq: 2,
            ..sample
        });
        assert_eq!(worker.dispatched_since_load_cpu, 2_000);
        worker.accept_load(crate::workers::WorkerLoadSnapshot {
            sample_seq: 2,
            observed_assign_seq: assign_seq,
            ..sample
        });
        assert_eq!(worker.dispatched_since_load_cpu, 2_000);
        worker.accept_load(crate::workers::WorkerLoadSnapshot {
            sample_seq: 3,
            observed_assign_seq: assign_seq,
            ..sample
        });
        assert_eq!(worker.dispatched_since_load_cpu, 0);
    }

    #[test]
    fn explicit_cpu_floor_is_protected_after_claiming_measured_slack() {
        for priority in [100, 200] {
            let cat = two_fleet_catalog();
            let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
            let worker = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
            let mut ops = Operations::new();
            let mut queue = OperationQueue::new(cat.len()).expect("queue");
            let existing = admit_op(
                &mut ops,
                &mut queue,
                "operations/existing",
                &[0],
                200,
                7_000,
                1,
            );
            let placed =
                place_operation(existing, &mut ops, &mut queue, &mut workers).expect("placed");
            let entry = workers.get_mut(worker).expect("worker");
            entry.accept_load(crate::workers::WorkerLoadSnapshot {
                observed_cpu_millicores: 2_000,
                non_guaranteed_observed_cpu_millicores: 2_000,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 4_800,
                sample_seq: 1,
                observed_assign_seq: placed.assign_seq,
                higher_tier_cpu: None,
            });
            assert_eq!(
                entry.effective_cpu_free(qos::PriorityTier::Background),
                4_800
            );
            let key = admit_op(
                &mut ops,
                &mut queue,
                "operations/floor",
                &[0],
                priority,
                4_801,
                1,
            );
            ops.get_mut(key).expect("operation").has_explicit_cpu_floor = true;
            assert!(!is_eligible(
                workers.get(worker).expect("worker"),
                ops.get(key).expect("op")
            ));
            assert!(place_operation(key, &mut ops, &mut queue, &mut workers).is_none());
            ops.cancel(key, &mut queue).expect("cancel blocked floor");
            let key = admit_op(
                &mut ops,
                &mut queue,
                "operations/fitting-floor",
                &[0],
                priority,
                4_800,
                1,
            );
            ops.get_mut(key).expect("operation").has_explicit_cpu_floor = true;
            let floor =
                place_operation(key, &mut ops, &mut queue, &mut workers).expect("measured slack");
            assert!(floor.guaranteed);
            let entry = workers.get(worker).expect("worker");
            assert_eq!(entry.ledger.reserved().cpu_millicores, 11_800);
            assert_eq!(entry.guaranteed_cpu_millicores(), 4_800);
            workers
                .on_attempt_aborted(
                    worker,
                    floor.reservation,
                    qos::classify(priority),
                    floor.guaranteed,
                    floor.assign_seq,
                )
                .expect("abort");
            assert_eq!(
                workers
                    .get(worker)
                    .expect("worker")
                    .guaranteed_cpu_millicores(),
                0
            );
        }
    }

    #[test]
    fn explicit_cpu_floor_blocks_reclaimed_backfill() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let worker = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let gate = admit_op(&mut ops, &mut queue, "operations/gate", &[0], 200, 8_000, 1);
        ops.get_mut(gate).expect("operation").has_explicit_cpu_floor = true;
        let placed = place_operation(gate, &mut ops, &mut queue, &mut workers).expect("placed");
        assert!(placed.guaranteed);
        let entry = workers.get_mut(worker).expect("worker");
        assert_eq!(entry.guaranteed_cpu_millicores(), 8_000);
        entry.accept_load(crate::workers::WorkerLoadSnapshot {
            non_guaranteed_observed_cpu_millicores: 0,
            observed_cpu_millicores: 0,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 6_800,
            sample_seq: 1,
            observed_assign_seq: placed.assign_seq,
            higher_tier_cpu: None,
        });
        let normal = admit_op(
            &mut ops,
            &mut queue,
            "operations/normal",
            &[0],
            100,
            1_000,
            1,
        );
        assert!(!is_eligible(
            workers.get(worker).expect("worker"),
            ops.get(normal).expect("operation")
        ));
    }

    #[test]
    fn tier_reclamation_charges_protected_reservations_before_they_start() {
        use crate::{HigherTierCpuLoad, PriorityTier, TierCpuLoad, WorkerLoadSnapshot};

        let catalog = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&catalog).expect("registry");
        let worker = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let whole = ActionResources {
            cpu_millicores: 8_000,
            ..ActionResources::default()
        };
        workers
            .commit_assignment(worker, whole, PriorityTier::Background, false)
            .expect("background assigned");
        let record = workers.get_mut(worker).expect("worker");
        let load = WorkerLoadSnapshot {
            observed_cpu_millicores: 8_000,
            non_guaranteed_observed_cpu_millicores: 8_000,
            cpu_psi_percent: 30,
            cpu_saturated: true,
            reclaimable_cpu_millicores: 0,
            sample_seq: 1,
            observed_assign_seq: record.last_assigned_seq,
            higher_tier_cpu: Some(HigherTierCpuLoad::new(
                TierCpuLoad {
                    cpu_psi_percent: None,
                    observed_millicores: 0,
                    elastic_millicores: 0,
                    saturated: false,
                },
                TierCpuLoad {
                    cpu_psi_percent: None,
                    observed_millicores: 0,
                    elastic_millicores: 0,
                    saturated: false,
                },
            )),
        };
        assert!(record.accept_load(load));
        workers
            .commit_assignment(worker, whole, PriorityTier::Gate, true)
            .expect("gate assigned");
        let record = workers.get_mut(worker).expect("worker");
        assert!(record.accept_load(WorkerLoadSnapshot {
            sample_seq: 2,
            observed_assign_seq: record.last_assigned_seq,
            ..load
        }));
        assert_eq!(record.effective_cpu_free(PriorityTier::Gate), 0);
        assert!(
            workers
                .commit_assignment(worker, whole, PriorityTier::Gate, true)
                .is_err()
        );
    }

    #[test]
    fn normal_cpu_burn_cannot_invade_explicit_floor_headroom() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let worker = register_worker(&mut workers, "preferred", "worker", 1, 16_000, 32);
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        for (name, cpu, has_explicit_cpu_floor) in [
            ("operations/floor", 8_000, true),
            ("operations/normal", 6_000, false),
        ] {
            let key = admit_op(&mut ops, &mut queue, name, &[0], 100, cpu, 1);
            ops.get_mut(key).expect("operation").has_explicit_cpu_floor = has_explicit_cpu_floor;
            let placed = place_operation(key, &mut ops, &mut queue, &mut workers).expect("placed");
            assert_eq!(placed.guaranteed, has_explicit_cpu_floor);
        }
        let entry = workers.get_mut(worker).expect("worker");
        let seq = entry.last_assigned_seq;
        entry.accept_load(crate::workers::WorkerLoadSnapshot {
            observed_cpu_millicores: 6_000,
            non_guaranteed_observed_cpu_millicores: 6_000,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 7_600,
            sample_seq: 1,
            observed_assign_seq: seq,
            higher_tier_cpu: None,
        });
        // Only the 2 unreserved physical cores remain; reclamation cannot invade explicit floors.
        assert_eq!(
            entry.effective_cpu_free(qos::PriorityTier::Background),
            2_000
        );
        entry.accept_load(crate::workers::WorkerLoadSnapshot {
            observed_cpu_millicores: 8_000,
            non_guaranteed_observed_cpu_millicores: 8_000,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 5_600,
            sample_seq: 2,
            observed_assign_seq: seq,
            higher_tier_cpu: None,
        });
        assert_eq!(entry.effective_cpu_free(qos::PriorityTier::Background), 0);
        entry.accept_load(crate::workers::WorkerLoadSnapshot {
            observed_cpu_millicores: 8_000,
            non_guaranteed_observed_cpu_millicores: 0,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 5_600,
            sample_seq: 3,
            observed_assign_seq: seq,
            higher_tier_cpu: None,
        });
        assert_eq!(
            entry.effective_cpu_free(qos::PriorityTier::Background),
            5_600
        );
    }

    #[test]
    fn idle_worker_preserves_full_physical_cpu_after_load_sample() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let worker = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let entry = workers.get_mut(worker).expect("worker");
        entry.accept_load(crate::workers::WorkerLoadSnapshot {
            observed_cpu_millicores: 200,
            non_guaranteed_observed_cpu_millicores: 0,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 6_600,
            sample_seq: 1,
            observed_assign_seq: 0,
            higher_tier_cpu: None,
        });
        assert_eq!(
            entry.effective_cpu_free(qos::PriorityTier::Background),
            8_000
        );
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let big = admit_op(&mut ops, &mut queue, "operations/big", &[0], 100, 8_000, 1);
        let placed = place_operation(big, &mut ops, &mut queue, &mut workers);
        assert!(placed.is_some());
    }

    #[test]
    fn measured_cpu_shortage_is_distinct_from_a_reservation_misfit() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).unwrap();
        let worker = register_worker(&mut workers, "preferred", "busy", 1, 8_000, 32);
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).unwrap();
        let busy = admit_op(&mut ops, &mut queue, "operations/busy", &[0], 100, 1_000, 1);
        let placed = place_operation(busy, &mut ops, &mut queue, &mut workers).unwrap();
        let record = workers.get_mut(worker).unwrap();
        record.accept_load(crate::workers::WorkerLoadSnapshot {
            observed_cpu_millicores: 6_000,
            non_guaranteed_observed_cpu_millicores: 6_000,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 800,
            sample_seq: 1,
            observed_assign_seq: placed.assign_seq,
            higher_tier_cpu: None,
        });
        assert!(!record.is_cpu_blocked(qos::PriorityTier::Interactive));
        assert_eq!(record.ledger.free().cpu_millicores, 7_000);
        let waits = admit_op(
            &mut ops,
            &mut queue,
            "operations/needs-spare",
            &[0],
            100,
            4_000,
            1,
        );
        assert!(place_operation(waits, &mut ops, &mut queue, &mut workers).is_none());
        assert_eq!(
            queue.pending_block(ops.get(waits).unwrap()),
            Some(Block::CpuSaturation)
        );
    }

    #[test]
    fn ranking_accounts_for_observed_cpu_spikes() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let hot = register_worker(&mut workers, "preferred", "hot", 1, 8_000, 32);
        let cool = register_worker(&mut workers, "preferred", "cool", 2, 8_000, 32);
        let load = crate::workers::WorkerLoadSnapshot {
            non_guaranteed_observed_cpu_millicores: 0,
            observed_cpu_millicores: 6_000,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 800,
            sample_seq: 1,
            observed_assign_seq: 0,
            higher_tier_cpu: None,
        };
        workers.get_mut(hot).expect("hot").accept_load(load);
        workers
            .get_mut(cool)
            .expect("cool")
            .accept_load(crate::workers::WorkerLoadSnapshot {
                non_guaranteed_observed_cpu_millicores: 0,
                observed_cpu_millicores: 1_000,
                ..load
            });
        assert!(
            compare_workers(
                workers.get(cool).expect("cool"),
                workers.get(hot).expect("hot")
            )
            .is_lt()
        );
    }

    #[test]
    fn operation_driven_prefers_higher_preference_fleet_over_idler_fallback() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");

        let pref = register_worker(&mut workers, "preferred", "i-pref", 1, 8_000, 16);
        let _fb = register_worker(&mut workers, "fallback", "i-fb", 2, 16_000, 32);

        // Give preferred worker 50% CPU load while fallback is 0% loaded.
        workers
            .commit_assignment(
                pref,
                ActionResources {
                    cpu_millicores: 4_000,
                    memory: Bytes::gib(1),
                    disk: Bytes::gib(1),
                },
                qos::PriorityTier::Background,
                false,
            )
            .expect("reserve");

        let op = admit_op(
            &mut ops,
            &mut queue,
            "operations/pref",
            &[0, 1],
            100,
            2_000,
            2,
        );
        let placed = place_operation(op, &mut ops, &mut queue, &mut workers).expect("placed");
        assert_eq!(placed.worker, pref);
        assert!(queue.is_empty());
        assert_eq!(ops.get(op).expect("op").stage, OperationStage::Running);
    }

    #[test]
    fn distributed_tie_breaks_cpu_fraction_then_gate_then_lru_then_worker_id() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");

        // Workers with identical capacity (8000m CPU):
        // w_a: 25% CPU reserved (2000/8000)
        // w_b: 50% CPU reserved (4000/8000)
        // w_c: 25% CPU reserved (1000/4000) -> same fraction as w_a, 1 gate_running
        // w_d: 25% CPU reserved (2000/8000), 0 gate_running, higher last_assigned_seq
        let w_b = register_worker(&mut workers, "preferred", "i-b", 2, 8_000, 16);
        let w_c = register_worker(&mut workers, "preferred", "i-c", 3, 4_000, 16);
        let w_d = register_worker(&mut workers, "preferred", "i-d", 4, 8_000, 16);
        let w_a = register_worker(&mut workers, "preferred", "i-a", 1, 8_000, 16);

        let r1k = ActionResources {
            cpu_millicores: 1_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        let r2k = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        let r4k = ActionResources {
            cpu_millicores: 4_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };

        workers
            .commit_assignment(w_b, r4k, qos::PriorityTier::Background, false)
            .expect("b");
        workers
            .commit_assignment(w_c, r1k, qos::PriorityTier::Gate, false)
            .expect("c");
        workers
            .commit_assignment(w_d, r2k, qos::PriorityTier::Background, false)
            .expect("d");
        // Keep w_a at 25% with seq=4? No, give w_a 0 gate_running and assign it BEFORE w_d?
        // Actually w_d got seq=3 above; let's assign w_a BEFORE w_d by committing w_a then w_d?
        // Here w_d already got seq=3, so if w_a gets seq=4, w_d has lower last_assigned_seq (LRU)!
        workers
            .commit_assignment(w_a, r2k, qos::PriorityTier::Background, false)
            .expect("a");

        // w_b has 50%; w_c has 25% + 1 gate; w_d and w_a have 25% + 0 gate, w_d has seq=3 < w_a seq=4.
        let op1 = admit_op(&mut ops, &mut queue, "operations/t1", &[0], 100, 1_000, 1);
        let p1 = place_operation(op1, &mut ops, &mut queue, &mut workers).expect("p1");
        assert_eq!(p1.worker, w_d);

        // Now test WorkerId tie-break when fraction, gate_running, and last_assigned_seq all match (0).
        let mut workers2 = WorkerRegistry::from_catalog(&cat).expect("registry2");
        let w_z = register_worker(&mut workers2, "preferred", "i-z", 9, 8_000, 16);
        let w_m = register_worker(&mut workers2, "preferred", "i-m", 8, 8_000, 16);
        let op2 = admit_op(&mut ops, &mut queue, "operations/t2", &[0], 100, 1_000, 1);
        let p2 = place_operation(op2, &mut ops, &mut queue, &mut workers2).expect("p2");
        assert_eq!(p2.worker, w_m);
        assert_ne!(w_z, w_m);
    }

    #[test]
    fn headroom_stays_on_one_worker_and_releases_on_cancellation() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let first = register_worker(&mut workers, "preferred", "i-first", 1, 8_000, 16);
        let second = register_worker(&mut workers, "preferred", "i-second", 2, 8_000, 16);
        let busy = ActionResources {
            cpu_millicores: 4_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        for worker in [first, second] {
            workers
                .commit_assignment(worker, busy, qos::PriorityTier::Background, false)
                .expect("busy");
        }
        let head = admit_op(
            &mut ops,
            &mut queue,
            "operations/head",
            &[0],
            100,
            8_000,
            16,
        );
        assert!(place_operation(head, &mut ops, &mut queue, &mut workers).is_none());
        workers
            .commit_assignment(
                second,
                ActionResources {
                    cpu_millicores: 1_000,
                    memory: Bytes::gib(1),
                    disk: Bytes::gib(1),
                },
                qos::PriorityTier::Background,
                false,
            )
            .expect("remaining work");
        workers
            .on_attempt_executed(second, busy, qos::PriorityTier::Background, false, 0)
            .expect("release");
        // The second worker is now emptier, but the hold must stay on the first.
        assert!(place_operation(head, &mut ops, &mut queue, &mut workers).is_none());
        let small = admit_op(
            &mut ops,
            &mut queue,
            "operations/small",
            &[0],
            100,
            1_000,
            1,
        );
        assert_eq!(
            place_operation(small, &mut ops, &mut queue, &mut workers)
                .expect("backfill")
                .worker,
            second
        );
        workers.set_disk_hold(second);
        let gate = admit_op(&mut ops, &mut queue, "operations/gate", &[0], 200, 1_000, 1);
        assert_eq!(
            place_operation(gate, &mut ops, &mut queue, &mut workers)
                .expect("higher priority")
                .worker,
            first
        );
        ops.cancel(head, &mut queue).expect("cancel");
        let next = admit_op(&mut ops, &mut queue, "operations/next", &[0], 100, 1_000, 1);
        assert_eq!(
            place_operation(next, &mut ops, &mut queue, &mut workers)
                .expect("released hold")
                .worker,
            first
        );
    }

    #[test]
    fn worker_scan_holds_headroom_and_retargets_after_disconnect() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let first = register_worker(&mut workers, "preferred", "i-first", 1, 8_000, 16);
        let second = register_worker(&mut workers, "preferred", "i-second", 2, 8_000, 16);
        let busy = ActionResources {
            cpu_millicores: 4_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        for worker in [first, second] {
            workers
                .commit_assignment(worker, busy, qos::PriorityTier::Background, false)
                .expect("busy");
        }
        let head = admit_op(
            &mut ops,
            &mut queue,
            "operations/head",
            &[0],
            200,
            8_000,
            16,
        );
        let small = admit_op(
            &mut ops,
            &mut queue,
            "operations/small",
            &[0],
            100,
            1_000,
            1,
        );
        let mut assigned = Vec::new();
        scan_queue_for_worker(first, 10, &mut ops, &mut queue, &mut workers, &mut assigned);
        assert!(
            assigned.is_empty(),
            "worker-driven backfill must honor the headroom hold"
        );
        workers.disconnect(first);
        assert!(place_operation(head, &mut ops, &mut queue, &mut workers).is_none());
        assert!(
            place_operation(small, &mut ops, &mut queue, &mut workers).is_none(),
            "replacement worker must drain"
        );
        workers
            .on_attempt_executed(second, busy, qos::PriorityTier::Background, false, 0)
            .expect("release");
        scan_queue_for_worker(
            second,
            10,
            &mut ops,
            &mut queue,
            &mut workers,
            &mut assigned,
        );
        assert_eq!(assigned.len(), 1);
        assert_eq!(assigned[0].operation, head);
    }

    #[test]
    fn worker_driven_scan_respects_priority_and_dispatch_scan_limit() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");

        // Enqueue 3 huge priority-200 ops (too big for worker), then 1 fitting priority-100 op.
        let _big1 = admit_op(
            &mut ops,
            &mut queue,
            "operations/big1",
            &[0],
            200,
            16_000,
            1,
        );
        let _big2 = admit_op(
            &mut ops,
            &mut queue,
            "operations/big2",
            &[0],
            200,
            16_000,
            1,
        );
        let _big3 = admit_op(
            &mut ops,
            &mut queue,
            "operations/big3",
            &[0],
            200,
            16_000,
            1,
        );
        let small = admit_op(
            &mut ops,
            &mut queue,
            "operations/small",
            &[0],
            100,
            2_000,
            2,
        );

        let w = register_worker(&mut workers, "preferred", "i-small", 1, 4_000, 8);
        let mut assigned = Vec::new();

        // With scan_limit = 2, scanning stops after skipping big1 and big2.
        scan_queue_for_worker(w, 2, &mut ops, &mut queue, &mut workers, &mut assigned);
        assert!(assigned.is_empty());

        // With scan_limit = 4, it skips the 3 big ops and assigns `small`.
        scan_queue_for_worker(w, 4, &mut ops, &mut queue, &mut workers, &mut assigned);
        assert_eq!(assigned.len(), 1);
        assert_eq!(assigned[0].operation, small);
        assert_eq!(queue.len(), 3);
        assert_eq!(ops.get(small).expect("op").stage, OperationStage::Running);
    }

    #[test]
    fn ineligible_workers_never_receive_assignments() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");

        let mut reg = WorkerRegistration {
            effective_max_inflight: None,
            protocol: gang_spi::WorkerProtocol::LegacyNativeLink,
            instance: Arc::new(InstanceId::try_new("i-1").expect("instance")),
            fleet: FleetName::try_new("preferred").expect("fleet"),
            gang_version: "0.3.9".to_owned(),
            properties: BTreeMap::new(),
            capacity: ActionResources {
                cpu_millicores: 8_000,
                memory: Bytes::gib(16),
                disk: Bytes::gib(100),
            },
            ceilings: ActionResources::default(),
            max_inflight: Some(NonZeroU32::MIN),
            single_use: false,
            environment: None,
            uuid_bytes: [1; 16],
        };
        let stale = workers
            .register(now(1), "0.3.9", false, reg.clone())
            .expect("stale");
        reg.protocol = gang_spi::WorkerProtocol::NativeV1;
        reg.gang_version = "0.3.8".to_owned();
        reg.uuid_bytes = [2; 16];
        let good = workers
            .register(now(1), "0.3.9", false, reg.clone())
            .expect("good");
        assert!(workers.get(stale).expect("legacy").is_current_build());
        assert!(!workers.get(stale).expect("legacy").is_compatible());
        assert!(!workers.get(good).expect("old native").is_current_build());

        let op1 = admit_op(&mut ops, &mut queue, "operations/1", &[0], 100, 1_000, 1);
        let op2 = admit_op(&mut ops, &mut queue, "operations/2", &[0], 100, 1_000, 1);

        // `stale` is skipped; `good` takes `op1` and hits `max_inflight = 1`.
        let p1 = place_operation(op1, &mut ops, &mut queue, &mut workers).expect("p1");
        assert_eq!(p1.worker, good);
        assert!(place_operation(op2, &mut ops, &mut queue, &mut workers).is_none());

        // Disk hold blocks dispatch until keepalive clears it.
        workers
            .on_attempt_aborted(
                good,
                p1.reservation,
                qos::PriorityTier::Background,
                false,
                0,
            )
            .expect("abort");
        assert!(workers.set_disk_hold(good));
        assert!(place_operation(op2, &mut ops, &mut queue, &mut workers).is_none());
        assert_eq!(workers.on_keepalive(good, now(2), None, None), Some(true));
        let p2 = place_operation(op2, &mut ops, &mut queue, &mut workers).expect("p2");
        assert_eq!(p2.worker, good);
        assert_ne!(stale, good);

        reg.instance = Arc::new(InstanceId::try_new("i-2").expect("instance"));
        reg.gang_version = "0.3.9".to_owned();
        reg.uuid_bytes = [3; 16];
        let current = workers
            .register(now(2), "0.3.9", false, reg)
            .expect("current");
        let op3 = admit_op(&mut ops, &mut queue, "operations/3", &[0], 100, 1_000, 1);
        assert!(workers.get(current).expect("current").is_current_build());
        assert_eq!(
            place_operation(op3, &mut ops, &mut queue, &mut workers)
                .expect("p3")
                .worker,
            current
        );
    }
}
