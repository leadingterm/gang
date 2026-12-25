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
//!   The first feasible fair candidate may also take an eager hold. A hold pins the worker the
//!   backfill shadow projection says the head fits first.

use std::cmp::Ordering;

use gang_types::ActionResources;

use crate::backfill::{Backfill, BackfillKind, ProjectedFit};
use crate::ledger::WorkerLedger;
use crate::operations::{Now, Operation, OperationKey, OperationStage, Operations};
use crate::pending::{Block, Coverage};
use crate::qos;
use crate::queue::{HeadroomRelease, NO_CURSOR, OperationQueue, QueueKey, ScanCursor};
use crate::workers::{Worker, WorkerKey, WorkerRegistry};

/// Which part of a placement scan found an assignment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanSegment {
    /// The head of the queue, and the only segment of operation- and worker-driven placement.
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
    /// Queue entry of the operation this assignment consumes; a later requeue does not change it.
    pub queued_at: Now,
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
    if worker.drain().blocks_assignment()
        || worker.is_single_use_exhausted()
        || !matches!(op.stage, OperationStage::Queued)
        || !serves_operation(worker, op)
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
    let fit_cpu = cpu_to_fit(worker, op);
    if fit_cpu > worker.effective_cpu_free(tier) {
        return Err(if fit_cpu <= free.cpu_millicores {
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
        worker
            .used_cpu_millicores(qos::PriorityTier::Background)
            .map_or(reserved, |used| reserved.max(used))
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
        if let Some((queue, entry)) = queued
            && let Some(head) = held
            && !hold_admits(queue, workers, fleet, head, entry)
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

/// Whether `worker` may run `op`: its fleet is a candidate and the worker reports exactly the
/// rootfs identity the action pins. A worker of a candidate fleet that a release left on an older
/// rootfs never receives an action pinned to the new one, so no result is keyed under a rootfs
/// that did not produce it.
fn serves_operation(worker: &Worker, op: &Operation) -> bool {
    op.candidates.contains(worker.fleet) && worker.environment() == Some(&op.environment)
}

fn fits_total(worker: &Worker, op: &Operation) -> bool {
    worker.can_drain()
        && serves_operation(worker, op)
        && WorkerLedger::new(worker.ledger.capacity()).fits(op.reservation)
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
        .holder_of(fleet, worker_key)
        .filter(|&head| head != entry)
}

/// Whether `head`'s hold on a worker in `fleet` lets `entry` use that worker.
///
/// A higher tier may use a held worker until the hold is one `[actions.headroom] wait` old; after
/// that the worker takes only its head, and the backfill that provably ends before the head could
/// start (the speculation rules). So a stream of higher-tier work cannot refill a worker as fast as
/// it drains: a hold within its tier's share that has not moved starts its head within one `wait`
/// plus the drain of the work running then, plus the CPU and disk admission of the head. A hold
/// beyond the share can be evicted, and a hold that moves keeps its age.
///
/// While the holder has spent its tier credit, a singleton fleet's hold yields to lower tiers that
/// still have credit. Same-tier work never passes. A yield never releases the hold: every
/// placement is checked against it again.
fn hold_admits(
    queue: &OperationQueue,
    workers: &WorkerRegistry,
    fleet: usize,
    head: QueueKey,
    entry: QueueKey,
) -> bool {
    (entry.tier() > head.tier() && queue.hold_is_young(fleet, head))
        || (entry.tier() < head.tier()
            && is_singleton_fleet(fleet, workers)
            && !queue.allows_dispatch_on_fleet(fleet, head.priority.0)
            && queue.allows_dispatch_on_fleet(fleet, entry.priority.0))
}

fn allows_held_dispatch(
    queue: &OperationQueue,
    op: &Operation,
    entry: QueueKey,
    fleet: usize,
) -> bool {
    queue.allows_dispatch_on_fleet(fleet, entry.priority.0) || !already_held(queue, entry, op)
}

/// The CPU an operation must find free to start: all of its reservation when the client floored it
/// or before the worker has reported any load, and what it is expected to use otherwise.
fn cpu_to_fit(worker: &Worker, op: &Operation) -> u64 {
    if protects_cpu(op) || worker.live_load.is_none() {
        op.reservation.cpu_millicores
    } else {
        op.expected_cpu_millicores
    }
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
    operations: &Operations,
    queue: &mut OperationQueue,
    workers: &WorkerRegistry,
    scanned_fleet: Option<usize>,
    mut projection: Option<&mut Backfill<'_>>,
) -> bool {
    if select_worker_for_operation(op, workers).is_some() {
        return false;
    }
    if let Some(fleet) = scanned_fleet
        && queue.held_by(fleet, entry).is_some()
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
            && start_headroom(
                fleet,
                entry,
                operations,
                queue,
                workers,
                projection.as_deref_mut(),
            )
        {
            return feasible_on_scanned;
        }
    }
    feasible_on_scanned
}

fn already_held(queue: &OperationQueue, entry: QueueKey, op: &Operation) -> bool {
    op.candidates
        .into_iter()
        .any(|fleet| queue.held_by(fleet, entry).is_some())
}

/// A singleton fleet has one drainable worker, so its one hold cannot leave a worker unheld.
fn is_singleton_fleet(fleet: usize, workers: &WorkerRegistry) -> bool {
    workers.drainable_workers(fleet) == 1
}

/// How many workers of `fleet` may be held at once: two fifths of its drainable workers, at least
/// one. A held worker only drains, so the limit is the share of the fleet that waiting heads take
/// out of use. Replaying a morning of production (12 workers, five shifts of the CPU-pressure
/// estimate), five holds finish the builds with an 8+ core action in 0.91 to 1.04 of today's time
/// (three holds: 1.08 to 1.28) and the others in 0.70 to 0.89, against holding all but one worker.
/// Two fifths rather than a third keeps that margin when Spot interruptions take drainable workers
/// away. The replay's error against production is about 10% in reserved CPU, so the numbers are a
/// guide, not a bound.
fn fleet_hold_limit(fleet: usize, workers: &WorkerRegistry) -> usize {
    (2 * workers.drainable_workers(fleet)).div_ceil(5).max(1)
}

/// Room `fleet` has for one more hold.
#[derive(Clone, Copy)]
enum HoldRoom {
    /// Under the fleet hold limit.
    Free,
    /// At the limit; this hold gives way.
    Evict(QueueKey),
}

/// How many of `limit` hold slots each tier in `demand` gets, by dispatch index: its share by
/// the weighted fair dispatch weights ([`qos::PriorityTier::dispatch_weight`]), the one fact for
/// how tiers share a fleet. Each demanding tier gets at least one slot while the limit allows,
/// the rest follows the weights by largest remainder (ties to the higher tier), and the shares
/// add up to the limit. With fewer slots than demanding tiers, the higher tiers get one each.
fn hold_shares(
    limit: usize,
    demand: [bool; qos::PriorityTier::DISPATCH_ORDER.len()],
) -> [usize; qos::PriorityTier::DISPATCH_ORDER.len()] {
    let mut shares = [0; qos::PriorityTier::DISPATCH_ORDER.len()];
    let tiers = qos::PriorityTier::DISPATCH_ORDER
        .into_iter()
        .filter(|tier| demand[tier.dispatch_index()]);
    if tiers.clone().count() > limit {
        for tier in tiers.take(limit) {
            shares[tier.dispatch_index()] = 1;
        }
        return shares;
    }
    let weight = |tier: qos::PriorityTier| u64::from(tier.dispatch_weight());
    let total_weight: u64 = tiers.clone().map(weight).sum();
    let slots = u64::try_from(limit).unwrap_or(u64::MAX);
    // Exact shares are `slots * weight / total_weight`; remainders rank who rounds up.
    let mut remainders = [0_u64; qos::PriorityTier::DISPATCH_ORDER.len()];
    let mut assigned = 0;
    for tier in tiers.clone() {
        let exact = slots * weight(tier);
        let index = tier.dispatch_index();
        let floor = usize::try_from(exact / total_weight).unwrap_or(limit);
        shares[index] = floor.max(1);
        remainders[index] = if floor == 0 { 0 } else { exact % total_weight };
        assigned += shares[index];
    }
    // Hand out what flooring left, largest remainder first; ties go to the higher tier.
    while assigned < limit {
        let Some(tier) = tiers.clone().max_by(|left, right| {
            remainders[left.dispatch_index()]
                .cmp(&remainders[right.dispatch_index()])
                .then_with(|| left.cmp(right))
        }) else {
            break;
        };
        shares[tier.dispatch_index()] += 1;
        remainders[tier.dispatch_index()] = 0;
        assigned += 1;
    }
    // Minimums can overshoot: take back from the largest share, the lowest tier on a tie.
    while assigned > limit {
        let Some(tier) = tiers
            .clone()
            .filter(|tier| shares[tier.dispatch_index()] > 1)
            .max_by(|left, right| {
                shares[left.dispatch_index()]
                    .cmp(&shares[right.dispatch_index()])
                    .then_with(|| right.cmp(left))
            })
        else {
            break;
        };
        shares[tier.dispatch_index()] -= 1;
        assigned -= 1;
    }
    shares
}

/// The hold that gives way in `fleet` so its holds fit `limit`, given `demand`: the youngest hold
/// of the lowest tier holding more than its [`hold_shares`] share.
fn borrowed_hold(
    fleet: usize,
    limit: usize,
    demand: [bool; qos::PriorityTier::DISPATCH_ORDER.len()],
    queue: &OperationQueue,
) -> Option<QueueKey> {
    let held = queue.holds_by_tier(fleet);
    let shares = hold_shares(limit, demand);
    queue.last_hold_where(fleet, |holder| {
        let tier = holder.tier().dispatch_index();
        held[tier] > shares[tier]
    })
}

/// Whether `head` may start a hold in `fleet`.
///
/// Under the fleet hold limit, any head may take a free slot, so slots a tier cannot use pass to
/// the others. At the limit the slots follow [`hold_shares`] among the tiers that hold or, like
/// `head`'s, have an aged blocked head: a tier under its share reclaims a slot another tier
/// borrowed, evicting the youngest hold of the lowest tier over its share, and a tier at its share
/// replaces only its own youngest hold, when that ranks below `head`.
fn hold_room(
    fleet: usize,
    head: QueueKey,
    queue: &OperationQueue,
    workers: &WorkerRegistry,
) -> Option<HoldRoom> {
    let limit = fleet_hold_limit(fleet, workers);
    let holds = queue.holds_by_tier(fleet);
    if holds.iter().sum::<usize>() < limit {
        return Some(HoldRoom::Free);
    }
    let tier = head.tier().dispatch_index();
    let mut demand = holds.map(|count| count > 0);
    demand[tier] = true;
    let victim = if holds[tier] < hold_shares(limit, demand)[tier] {
        borrowed_hold(fleet, limit, demand, queue)
    } else {
        queue
            .last_hold_where(fleet, |holder| holder.tier() == head.tier())
            .filter(|&youngest| youngest > head)
    };
    victim.map(HoldRoom::Evict)
}

/// Whether a Gate `head` may pin the worker `holder` pins for a lower tier: only when that hold
/// is beyond its tier's [`hold_shares`] share, counting `head`'s tier as demanding. A tier's
/// holds within its share are its guarantee and are never preempted; the ones beyond it, its
/// youngest, borrow slots other tiers may reclaim.
fn gate_preempts(
    fleet: usize,
    head: QueueKey,
    holder: QueueKey,
    queue: &OperationQueue,
    workers: &WorkerRegistry,
) -> bool {
    if !head.tier().is_gate() || holder.tier() >= head.tier() {
        return false;
    }
    let holds = queue.holds_by_tier(fleet);
    let mut demand = holds.map(|count| count > 0);
    demand[head.tier().dispatch_index()] = true;
    let share =
        hold_shares(fleet_hold_limit(fleet, workers), demand)[holder.tier().dispatch_index()];
    let rank = queue
        .headrooms(fleet)
        .filter(|&(other, _)| other.tier() == holder.tier() && other < holder)
        .count();
    rank >= share
}

/// Whether `occupant`'s hold has somewhere to go when another head takes its worker: `freed`,
/// the worker that head leaves, or an unheld worker it can drain.
fn can_move_aside(
    fleet: usize,
    occupant: QueueKey,
    freed: Option<WorkerKey>,
    operations: &Operations,
    queue: &OperationQueue,
    workers: &WorkerRegistry,
) -> bool {
    let Some(op) = operations.get(occupant.key) else {
        return false;
    };
    let drains = |key: WorkerKey| {
        workers
            .get(key)
            .is_some_and(|worker| can_start_drain(worker, op))
    };
    freed.is_some_and(drains)
        || workers
            .fleet_workers(fleet)
            .iter()
            .any(|&key| queue.holder_of(fleet, key).is_none() && drains(key))
}

/// Moves `occupant`'s hold to the unheld worker it is projected to fit first, so another head can
/// take the worker it pins. Returns `false` when it can drain none.
fn move_aside(
    fleet: usize,
    occupant: QueueKey,
    operations: &Operations,
    queue: &mut OperationQueue,
    workers: &WorkerRegistry,
    projection: Option<&mut Backfill<'_>>,
) -> bool {
    let Some(refuge) = pin_worker(
        fleet,
        occupant,
        |_| false,
        operations,
        queue,
        workers,
        projection,
    ) else {
        return false;
    };
    queue.move_headroom(fleet, occupant, refuge.key, refuge.fit.map(|fit| fit.at));
    true
}

/// A worker `head` could drain, with the facts that rank it as a pin.
#[derive(Clone, Copy)]
struct PinCandidate<'a> {
    key: WorkerKey,
    worker: &'a Worker,
    /// Head of the hold on this worker that pinning it displaces.
    occupied: Option<QueueKey>,
    /// When the head is projected to fit; unknown without a projection.
    fit: Option<ProjectedFit>,
    /// Whether the head fits the worker now. Projections never precede now, so a worker whose
    /// late attempts are due now ties with this one on `fit` but starts the head later.
    ready: bool,
}

impl PinCandidate<'_> {
    /// The earliest projected fit first, unknown fits last, a worker the head fits now ahead of
    /// one only projected to free now; then an unheld worker over one whose hold would be
    /// displaced; then placement rank.
    fn rank(&self, other: &Self) -> Ordering {
        let at = |candidate: &Self| candidate.fit.map(|fit| fit.at);
        at(self)
            .is_none()
            .cmp(&at(other).is_none())
            .then_with(|| at(self).cmp(&at(other)))
            .then_with(|| other.ready.cmp(&self.ready))
            .then_with(|| self.occupied.is_some().cmp(&other.occupied.is_some()))
            .then_with(|| compare_workers(self.worker, other.worker))
    }

    /// Whether a hold whose head does not fit its own worker, projected at `own`, moves here.
    ///
    /// The head must start here strictly sooner, and on firm ground: either it fits now, or this
    /// worker's firm fit precedes the pin's own. A guess about a late attempt ranks a new pin but
    /// never lures an existing one, while a pin that itself rests on a guess yields to any firm
    /// fit that is sooner.
    fn precedes(&self, own: Option<ProjectedFit>) -> bool {
        let Some(fit) = self.fit else {
            return false;
        };
        let Some(own) = own else {
            return true;
        };
        let sooner = fit.at < own.at || (fit.at == own.at && self.ready);
        let firm = self.ready
            || fit
                .firm
                .is_some_and(|firm| own.firm.is_none_or(|own| firm < own));
        sooner && firm
    }
}

/// Picks the worker `head` drains: the one it is projected to fit first.
///
/// Holds pin distinct workers: a held worker is a candidate only when `may_take` accepts its
/// hold's head; every other held worker is skipped, the head's own included. `may_take` is asked
/// only about a worker that would rank first, so it may be costly.
fn pin_worker<'a>(
    fleet: usize,
    head: QueueKey,
    may_take: impl Fn(QueueKey) -> bool,
    operations: &Operations,
    queue: &OperationQueue,
    workers: &'a WorkerRegistry,
    mut projection: Option<&mut Backfill<'_>>,
) -> Option<PinCandidate<'a>> {
    let op = operations.get(head.key)?;
    let mut best: Option<PinCandidate<'a>> = None;
    for &key in workers.fleet_workers(fleet) {
        let Some(worker) = workers.get(key) else {
            continue;
        };
        let occupied = queue.holder_of(fleet, key);
        if occupied == Some(head) || !can_start_drain(worker, op) {
            continue;
        }
        let fit = projection
            .as_deref_mut()
            .and_then(|backfill| backfill.projected_start(operations, head, key, worker));
        let candidate = PinCandidate {
            key,
            worker,
            occupied,
            fit,
            ready: check_worker(worker, op).is_ok(),
        };
        if best.is_none_or(|current| candidate.rank(&current).is_lt())
            && occupied.is_none_or(&may_take)
        {
            best = Some(candidate);
        }
    }
    best
}

/// Starts `head`'s hold on the worker it is projected to fit first.
///
/// Every blocked head may hold one worker, within [`hold_room`]. It may pin the worker of the
/// hold it evicts, and a Gate head a worker held for a lower tier beyond that tier's share
/// ([`gate_preempts`]) when that hold can move aside, to the evicted hold's worker or an unheld
/// one; the hold that gives way is always the one [`hold_room`] chose.
fn start_headroom(
    fleet: usize,
    head: QueueKey,
    operations: &Operations,
    queue: &mut OperationQueue,
    workers: &WorkerRegistry,
    mut projection: Option<&mut Backfill<'_>>,
) -> bool {
    if queue.held_by(fleet, head).is_some()
        || !queue.allows_dispatch_on_fleet(fleet, head.priority.0)
    {
        return false;
    }
    let Some(room) = hold_room(fleet, head, queue, workers) else {
        return false;
    };
    let victim = match room {
        HoldRoom::Free => None,
        HoldRoom::Evict(victim) => Some(victim),
    };
    let freed = victim.and_then(|victim| queue.held_by(fleet, victim));
    let may_take = |held| {
        Some(held) == victim
            || (gate_preempts(fleet, head, held, queue, workers)
                && can_move_aside(fleet, held, freed, operations, queue, workers))
    };
    let Some(pin) = pin_worker(
        fleet,
        head,
        may_take,
        operations,
        queue,
        workers,
        projection.as_deref_mut(),
    ) else {
        return false;
    };
    if let Some(victim) = victim {
        queue.clear_headroom(fleet, victim, HeadroomRelease::Displaced);
    }
    if let Some(occupant) = pin.occupied.filter(|&occupant| Some(occupant) != victim)
        && !move_aside(fleet, occupant, operations, queue, workers, projection)
    {
        queue.clear_headroom(fleet, occupant, HeadroomRelease::Displaced);
    }
    queue.hold_headroom(fleet, head, pin.key, pin.fit.map(|fit| fit.at));
    true
}

/// Re-plans every hold, oldest head first, the way conservative backfill re-plans its
/// reservations. A scan runs it only when something could let a head start sooner: capacity
/// released on the fleet, a worker that came, left or changed eligibility, a hold that left, a
/// holder whose reservation changed, or a held worker past its projected drain by the overdue
/// horizon.
///
/// A head that cannot start on its pin moves where [`PinCandidate::precedes`] allows: to a free
/// worker, to one a younger hold of its tier pins, or, for a Gate head with dispatch credit, to
/// one a lower tier holds beyond its share ([`gate_preempts`]) that can move aside. The hold it
/// takes over moves to the worker the head leaves when it can drain that worker, else to its best
/// unheld fit; one with nowhere to go is parked ([`return_parked_holds`]). Older heads never lose
/// a worker to younger ones and a move needs a strictly earlier start, so pins never oscillate.
/// A hold that stays is re-planned no later than `overdue_horizon` after its worker's projected
/// drain.
fn replan_holds(
    fleet: usize,
    queue: &mut OperationQueue,
    operations: &Operations,
    workers: &WorkerRegistry,
    projection: Option<&mut Backfill<'_>>,
) {
    let Some(projection) = projection else {
        return;
    };
    let mut after = None;
    while let Some((head, pinned)) = queue.next_headroom(fleet, after) {
        after = Some(head);
        let Some((op, worker)) = operations.get(head.key).zip(workers.get(pinned)) else {
            queue.set_headroom_drain(fleet, head, None);
            continue;
        };
        if check_worker(worker, op).is_ok() {
            queue.set_headroom_drain(fleet, head, None);
            continue;
        }
        let own = projection.projected_start(operations, head, pinned, worker);
        let displaces = queue.allows_dispatch_on_fleet(fleet, head.priority.0);
        let may_take = |held: QueueKey| {
            (held.tier() == head.tier() && held > head)
                || (displaces
                    && gate_preempts(fleet, head, held, queue, workers)
                    && can_move_aside(fleet, held, Some(pinned), operations, queue, workers))
        };
        let sooner = pin_worker(
            fleet,
            head,
            may_take,
            operations,
            queue,
            workers,
            Some(&mut *projection),
        )
        .filter(|pin| pin.precedes(own));
        let Some(pin) = sooner else {
            queue.set_headroom_drain(fleet, head, own.map(|fit| fit.at));
            continue;
        };
        let drain = pin.fit.map(|fit| fit.at);
        let Some(occupant) = pin.occupied else {
            queue.move_headroom(fleet, head, pin.key, drain);
            continue;
        };
        let takes_leftover = operations
            .get(occupant.key)
            .is_some_and(|occupant_op| can_start_drain(worker, occupant_op));
        if takes_leftover {
            let occupant_drain = projection
                .projected_start(operations, occupant, pinned, worker)
                .map(|fit| fit.at);
            queue.swap_headroom(fleet, (head, drain), (occupant, occupant_drain));
            continue;
        }
        if !move_aside(
            fleet,
            occupant,
            operations,
            queue,
            workers,
            Some(&mut *projection),
        ) {
            queue.park_headroom(fleet, occupant);
        }
        queue.move_headroom(fleet, head, pin.key, drain);
    }
}

/// Returns each hold [`replan_holds`] parked to its best unheld worker, while the fleet has room
/// for it without displacing another. A returning hold needs no tier credit: it was never
/// released.
fn return_parked_holds(
    fleet: usize,
    queue: &mut OperationQueue,
    operations: &Operations,
    workers: &WorkerRegistry,
    mut projection: Option<&mut Backfill<'_>>,
) {
    let mut after = None;
    while let Some(head) = queue.next_parked(fleet, after) {
        after = Some(head);
        if !matches!(hold_room(fleet, head, queue, workers), Some(HoldRoom::Free)) {
            continue;
        }
        let pin = pin_worker(
            fleet,
            head,
            |_| false,
            operations,
            queue,
            workers,
            projection.as_deref_mut(),
        );
        if let Some(pin) = pin.filter(|pin| pin.occupied.is_none()) {
            queue.unpark_headroom(fleet, head, pin.key, pin.fit.map(|fit| fit.at));
        }
    }
}

fn refresh_headroom(queue: &mut OperationQueue, operations: &Operations, workers: &WorkerRegistry) {
    for fleet in 0..queue.fleet_count() {
        let mut after = None;
        while let Some((head, pinned_worker)) = queue.next_headroom(fleet, after) {
            after = Some(head);
            let feasible = operations
                .get(head.key)
                .zip(workers.get(pinned_worker))
                .is_some_and(|(op, worker)| {
                    op.stage == OperationStage::Queued && fits_total(worker, op)
                });
            if !feasible {
                queue.clear_headroom(fleet, head, HeadroomRelease::Ineligible);
            }
        }
        let limit = fleet_hold_limit(fleet, workers);
        let excess = queue.headrooms(fleet).count().saturating_sub(limit);
        for _ in 0..excess {
            let demand = queue.holds_by_tier(fleet).map(|count| count > 0);
            let Some(head) = borrowed_hold(fleet, limit, demand, queue) else {
                break;
            };
            queue.clear_headroom(fleet, head, HeadroomRelease::Capacity);
        }
    }
}

/// EASY backfill's reservation: an action whose placement just failed for capacity, fitting no
/// worker of its fleets now, holds a worker in `fleet` once it has aged, within [`hold_room`];
/// before it has aged it schedules the check for when it will. An action that fits a worker is
/// left to placement, so the hold goes to the first action of its tier that cannot start, not to
/// the queue front. Returns whether the action holds a worker in `fleet`.
fn hold_blocked(
    fleet: usize,
    entry: QueueKey,
    reason: Block,
    operations: &Operations,
    queue: &mut OperationQueue,
    workers: &WorkerRegistry,
    projection: Option<&mut Backfill<'_>>,
) -> bool {
    let Some(op) = operations.get(entry.key) else {
        return false;
    };
    if queue.held_by(fleet, entry).is_some() {
        return true;
    }
    // A head that fits a worker only past a lower tier's old hold is refused by that hold, not by
    // capacity; it holds like any other head that cannot start.
    let behind_old_hold = matches!(reason, Block::HeldBy { head, .. }
        if entry.tier() > head.tier() && !queue.hold_is_young(fleet, head));
    let blocked = (reason.is_capacity() && select_worker_for_operation(op, workers).is_none()
        || behind_old_hold)
        && !already_held(queue, entry, op)
        && workers
            .fleet_workers(fleet)
            .iter()
            .filter_map(|&key| workers.get(key))
            .any(|worker| can_start_drain(worker, op));
    if !blocked {
        return false;
    }
    let queued_at = op.queued_since.tick;
    if !queue.has_aged(queued_at) {
        queue.note_unaged(fleet, entry.tier(), queued_at);
        return false;
    }
    start_headroom(fleet, entry, operations, queue, workers, projection)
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
    mut backfill: Option<&mut Backfill<'_>>,
) -> Option<PlacedAssignment> {
    refresh_headroom(queue, operations, workers);
    let op = operations.get(op_key)?;
    let entry = QueueKey::new(op.priority, op.seq, op_key);
    let selection = select_worker(op, workers, Some((queue, entry)));
    let resolved = resolve_backfill(
        selection,
        entry,
        op,
        operations,
        queue,
        workers,
        backfill.as_deref_mut(),
    );
    let (worker_key, fill) = match resolved {
        Ok(worker) => worker,
        Err(reason) => {
            let _ = hold_headroom(
                entry,
                op,
                operations,
                queue,
                workers,
                None,
                backfill.as_deref_mut(),
            );
            for fleet in op.candidates {
                if hold_blocked(
                    fleet,
                    entry,
                    reason,
                    operations,
                    queue,
                    workers,
                    backfill.as_deref_mut(),
                ) {
                    break;
                }
            }
            let fleet = match reason {
                Block::HeldBy { worker, .. } => workers.get(worker).map(|worker| worker.fleet),
                _ => None,
            };
            queue.record_block(operations, entry, fleet, reason, Coverage::All);
            return None;
        }
    };
    let mut assignment = commit_operation(
        op_key,
        worker_key,
        ScanSegment::Head,
        operations,
        queue,
        workers,
    )?;
    assignment.backfill = fill;
    Some(assignment)
}

fn resolve_backfill(
    selection: Result<WorkerKey, Block>,
    entry: QueueKey,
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
                    && queue.holder_of(record.fleet, worker).is_none())
                .then_some(BackfillKind::Extra)
            });
            Ok((worker, fill))
        }
        (Ok(worker), None) => Ok((worker, None)),
        (Err(reason), Some(backfill)) => {
            speculate(reason, entry, op, operations, queue, workers, backfill)
        }
        (Err(reason), None) => Err(reason),
    }
}

/// Tries a revocable lease on the held worker that blocked `entry`, then on each other held
/// worker of that fleet whose hold `entry` cannot pass, at most the fleet's hold limit in all.
fn speculate(
    blocked: Block,
    entry: QueueKey,
    op: &Operation,
    operations: &Operations,
    queue: &mut OperationQueue,
    workers: &WorkerRegistry,
    backfill: &mut Backfill<'_>,
) -> Result<(WorkerKey, Option<BackfillKind>), Block> {
    let first = backfill.try_place(blocked, op, operations, queue, workers);
    let Err(Block::HeldBy {
        worker: first_worker,
        ..
    }) = first
    else {
        return first;
    };
    let Some(fleet) = workers.get(first_worker).map(|worker| worker.fleet) else {
        return first;
    };
    let mut after = None;
    for _ in 0..fleet_hold_limit(fleet, workers) {
        let Some((head, worker)) = queue.next_headroom(fleet, after) else {
            break;
        };
        after = Some(head);
        let blocks_entry = head != entry
            && worker != first_worker
            && workers
                .get(worker)
                .is_some_and(|record| check_worker(record, op).is_ok())
            && !hold_admits(queue, workers, fleet, head, entry);
        if !blocks_entry {
            continue;
        }
        let blocked_here = Block::HeldBy { head, worker };
        if let Ok(placed) = backfill.try_place(blocked_here, op, operations, queue, workers) {
            return Ok(placed);
        }
    }
    first
}

fn commit_operation(
    op_key: OperationKey,
    worker_key: WorkerKey,
    segment: ScanSegment,
    operations: &mut Operations,
    queue: &mut OperationQueue,
    workers: &mut WorkerRegistry,
) -> Option<PlacedAssignment> {
    let op = operations.get(op_key)?;
    let reservation = op.reservation;
    let expected_cpu = op.expected_cpu_millicores;
    let priority = op.priority;
    let queued_at = op.queued_at;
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
        .commit_assignment(worker_key, reservation, tier, guaranteed, expected_cpu)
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
        queued_at,
        cpu_weight,
        guaranteed,
        assign_seq,
        backfill: None,
        segment,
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
                let Some(head) = other_head(queue, entry, key, fleet) else {
                    return Ok(key);
                };
                if !hold_admits(queue, workers, fleet, head, entry) {
                    return Err(Block::HeldBy { head, worker: key });
                }
                let unheld = select_fleet_worker(op, fleet, workers, Some((queue, entry)))
                    .ok()
                    .filter(|&candidate| other_head(queue, entry, candidate, fleet).is_none());
                Ok(unheld.unwrap_or(key))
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

/// A head that just dispatched left its hold: the holds it displaced in re-planning take their
/// best workers again before the tier scan offers what that dispatch left to anyone else, and
/// the parked holds that found none are released.
fn replan_after_heads(
    fleet: usize,
    queue: &mut OperationQueue,
    operations: &Operations,
    workers: &WorkerRegistry,
    mut backfill: Option<&mut Backfill<'_>>,
) {
    if queue.take_replan(fleet) {
        replan_holds(fleet, queue, operations, workers, backfill.as_deref_mut());
        return_parked_holds(fleet, queue, operations, workers, backfill);
    }
    queue.release_parked(fleet);
}

pub(crate) fn scan_queue(
    target: ScanTarget,
    scan_limit: usize,
    operations: &mut Operations,
    queue: &mut OperationQueue,
    workers: &mut WorkerRegistry,
    out: &mut Vec<PlacedAssignment>,
    mut backfill: Option<&mut Backfill<'_>>,
) {
    out.clear();
    refresh_headroom(queue, operations, workers);
    let Some(fleet) = target.fleet(workers) else {
        return;
    };
    let fleet_scan = matches!(target, ScanTarget::Fleet(_));
    if fleet_scan {
        queue.begin_scan(fleet);
    }
    // Both marks are consumed: one re-plan answers every event since the last.
    if workers.take_released(fleet) | queue.take_replan(fleet) {
        replan_holds(fleet, queue, operations, workers, backfill.as_deref_mut());
    }
    let mut target = target;
    let mut after = None;
    while let Some((head, worker)) = queue.next_headroom(fleet, after) {
        after = Some(head);
        if matches!(target, ScanTarget::Worker(key) if key != worker) {
            continue;
        }
        let worker_check = workers
            .get(worker)
            .zip(operations.get(head.key))
            .ok_or(Block::NoFittingWorker)
            .and_then(|(worker, op)| check_worker(worker, op));
        if worker_check.is_err() {
            continue;
        }
        if !queue.allows_dispatch_on_fleet(fleet, head.priority.0) {
            target = ScanTarget::Fleet(fleet);
            continue;
        }
        if let Some(assignment) = commit_operation(
            head.key,
            worker,
            ScanSegment::Head,
            operations,
            queue,
            workers,
        ) {
            out.push(assignment);
        }
    }
    replan_after_heads(fleet, queue, operations, workers, backfill.as_deref_mut());
    // The head segment inspects at most `scan_limit` blocked entries from the head of every tier.
    // Only when it runs out of budget does a fleet scan continue, with a budget of its own, from
    // where the previous continuation stopped. Placeable work behind a long run of blocked
    // entries is therefore reached in bounded time, yet it only gets capacity the head segment
    // could not use, and the work per scan is at most twice the limit.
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
        SegmentEnd::Exhausted if fleet_scan => {
            let mut resume = resume_start(scan.queue.scan_cursor(fleet), head_end);
            match scan.segment(ScanSegment::Resume, &mut resume) {
                SegmentEnd::Exhausted | SegmentEnd::Full => Some(resume),
                SegmentEnd::End => Some(NO_CURSOR),
            }
        }
        SegmentEnd::Exhausted | SegmentEnd::Full => None,
        SegmentEnd::End => Some(NO_CURSOR),
    };
    if let (true, Some(cursor)) = (fleet_scan, cursor) {
        scan.queue.set_scan_cursor(fleet, cursor);
    }
}

/// Gives a blocked entry the holds the placement rules allow it. Both segments of a scan call
/// it: where an entry sits in the queue never changes which rules apply to it.
#[allow(clippy::too_many_arguments)]
fn hold_on_block(
    fleet: usize,
    entry: QueueKey,
    op: &Operation,
    reason: Block,
    operations: &Operations,
    queue: &mut OperationQueue,
    workers: &WorkerRegistry,
    mut backfill: Option<&mut Backfill<'_>>,
    saw_feasible: &mut [bool; 2],
) {
    let seen = &mut saw_feasible[usize::from(entry.tier().is_gate())];
    if !*seen
        && hold_headroom(
            entry,
            op,
            operations,
            queue,
            workers,
            Some(fleet),
            backfill.as_deref_mut(),
        )
    {
        *seen = true;
    }
    let _ = hold_blocked(fleet, entry, reason, operations, queue, workers, backfill);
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
    /// How much of an operation's candidate fleets this scan evaluated it against.
    fn coverage(&self, candidates: gang_types::FleetSet) -> Coverage {
        match self.target {
            ScanTarget::Fleet(fleet)
                if candidates.into_iter().all(|candidate| candidate <= fleet) =>
            {
                Coverage::All
            }
            ScanTarget::Fleet(_) | ScanTarget::Worker(_) => Coverage::Part,
        }
    }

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
                entry,
                op,
                self.operations,
                self.queue,
                self.workers,
                self.backfill.as_deref_mut(),
            ) {
                Ok(worker) => worker,
                Err(reason) => {
                    self.queue.count_scan_entry(segment, false);
                    hold_on_block(
                        self.fleet,
                        entry,
                        op,
                        reason,
                        self.operations,
                        self.queue,
                        self.workers,
                        self.backfill.as_deref_mut(),
                        &mut self.saw_feasible,
                    );
                    let coverage = self.coverage(op.candidates);
                    self.queue.record_block(
                        self.operations,
                        entry,
                        Some(self.fleet),
                        reason,
                        coverage,
                    );
                    skipped = skipped.saturating_add(1);
                    if skipped >= self.limit {
                        self.queue.yield_scan(self.fleet, entry.priority.0);
                        return SegmentEnd::Exhausted;
                    }
                    continue;
                }
            };
            let committed = commit_operation(
                entry.key,
                worker_key,
                segment,
                self.operations,
                self.queue,
                self.workers,
            );
            self.queue.count_scan_entry(segment, committed.is_some());
            if let Some(mut assignment) = committed {
                assignment.backfill = fill;
                self.out.push(assignment);
            }
            if self.target.is_full(self.workers) {
                return SegmentEnd::Full;
            }
        }
        SegmentEnd::End
    }
}

/// Where the resume segment starts in each tier: after both the previous continuation and the
/// head segment, whichever got further. The cursor therefore only moves forward until it reaches
/// the end of the queue and clears; tier fronts are covered by the head segment, which rotates
/// through the tiers, and by the scan after each wrap.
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
    use crate::OldestQueued;
    use crate::backfill::ReleaseSchedules;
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
                instance: Arc::new(InstanceId::try_new(instance).expect("instance")),
                instance_type: None,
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
                environment: Some("host:test".parse().expect("identity")),
                uuid_bytes: [seed; 16],
            },
        )
        .expect("register worker")
    }

    fn register_worker_on(
        reg: &mut WorkerRegistry,
        fleet: &str,
        instance: &str,
        seed: u8,
        environment: &str,
    ) -> WorkerKey {
        reg.register(
            now(1),
            "0.3.9",
            false,
            WorkerRegistration {
                effective_max_inflight: None,
                instance: Arc::new(InstanceId::try_new(instance).expect("instance")),
                instance_type: None,
                fleet: FleetName::try_new(fleet).expect("fleet"),
                gang_version: "0.3.9".to_owned(),
                properties: BTreeMap::new(),
                capacity: ActionResources {
                    cpu_millicores: 8_000,
                    memory: Bytes::gib(16),
                    disk: Bytes::gib(100),
                },
                ceilings: ActionResources {
                    cpu_millicores: 8_000,
                    memory: Bytes::gib(16),
                    disk: Bytes::gib(100),
                },
                max_inflight: None,
                single_use: false,
                environment: Some(environment.parse().expect("identity")),
                uuid_bytes: [seed; 16],
            },
        )
        .expect("register worker")
    }

    fn new_operation(
        name: &str,
        candidates: &[usize],
        priority: i32,
        cpu_millicores: u64,
        mem_gib: u64,
    ) -> NewOperation {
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
            candidates: FleetSet::try_from_indices(candidates.iter().copied()).expect("candidates"),
            priority,
            environment: "host:test".parse().expect("identity"),
            has_explicit_cpu_floor: false,
            reservation: ActionResources {
                cpu_millicores,
                memory: Bytes::gib(mem_gib),
                disk: Bytes::gib(1),
            },
            expected_cpu_millicores: cpu_millicores,
            learned_reservation: None,
            initial_watchers: 1,
        }
    }

    fn admit_new(
        ops: &mut Operations,
        queue: &mut OperationQueue,
        new: NewOperation,
    ) -> OperationKey {
        let AdmitOutcome::Inserted { key, .. } = ops.admit(new, now(1), queue) else {
            panic!("expected insert");
        };
        key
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

    fn admit_reservation(
        ops: &mut Operations,
        queue: &mut OperationQueue,
        name: &str,
        priority: i32,
        reservation: ActionResources,
    ) -> OperationKey {
        admit_to(ops, queue, name, &[0], priority, reservation)
    }

    fn admit_to(
        ops: &mut Operations,
        queue: &mut OperationQueue,
        name: &str,
        candidates: &[usize],
        priority: i32,
        reservation: ActionResources,
    ) -> OperationKey {
        let new = NewOperation {
            reservation,
            expected_cpu_millicores: reservation.cpu_millicores,
            ..new_operation(name, candidates, priority, 0, 0)
        };
        admit_new(ops, queue, new)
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
        let new = new_operation(name, candidates, priority, cpu_millicores, mem_gib);
        let AdmitOutcome::Inserted { key, .. } = ops.admit(new, now(at_secs), queue) else {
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
        queue.hold_headroom(0, entry, worker, None);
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
        let attempts = crate::Attempts::new();
        let mut schedules = ReleaseSchedules::default();
        let mut backfill = Backfill::new(
            now,
            Duration::from_secs(30),
            Duration::from_mins(1),
            &attempts,
            &mut durations,
            &mut schedules,
        );
        let blocked = Block::HeldBy {
            head: entry,
            worker,
        };
        assert_eq!(
            backfill.try_place(blocked, ops.get(fill).unwrap(), &ops, &mut queue, &workers),
            Err(blocked)
        );
    }

    #[test]
    fn hold_pins_the_earliest_projected_fit() {
        let catalog = FleetCatalog::try_new(vec![fleet_props("pool")]).unwrap();
        let mut workers = WorkerRegistry::from_catalog(&catalog).unwrap();
        for seed in 1..=4 {
            register_worker(&mut workers, "pool", &format!("i-{seed}"), seed, 8_000, 32);
        }
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(catalog.len()).unwrap();
        let mut attempts = crate::Attempts::new();
        let mut durations = crate::ActionDurations::new(
            std::num::NonZeroUsize::new(8).unwrap(),
            gang_config::ActionsConfig::default().history_window,
        );
        let now = now(2);
        // Placement rank follows assignment order: least recently assigned ranks first.
        let fills = [
            ("Unknown", None),
            ("Fill", Some(300)),
            ("Fill", Some(100)),
            ("Fill", Some(100)),
        ];
        let mut by_rank = Vec::new();
        for (index, (mnemonic, runtime_secs)) in fills.into_iter().enumerate() {
            let name = format!("operations/fill-{index}");
            let fill = admit_op(&mut ops, &mut queue, &name, &[0], 100, 6_000, 4);
            let target = format!("//pin:fill-{index}");
            if let Some(secs) = runtime_secs {
                durations.record(&target, mnemonic, secs * 1_000, now.wall);
            }
            let op = ops.get_mut(fill).unwrap();
            op.target = Some(gang_types::TargetLabel::try_new(target).unwrap());
            op.mnemonic = Some(gang_types::Mnemonic::try_new(mnemonic).unwrap());
            let placed = place_operation(fill, &mut ops, &mut queue, &mut workers).unwrap();
            let id = gang_types::AttemptId::from_random_bytes([u8::try_from(index).unwrap(); 16]);
            attempts
                .dispatch(
                    placed,
                    id,
                    now,
                    Duration::from_mins(1),
                    Duration::from_mins(10),
                )
                .unwrap();
            by_rank.push(placed.worker);
        }
        let head = admit_op(&mut ops, &mut queue, "operations/head", &[0], 200, 6_000, 4);
        let op = ops.get(head).unwrap();
        let entry = QueueKey::new(op.priority, op.seq, head);
        let unprojected = pin_worker(0, entry, |_| false, &ops, &queue, &workers, None);
        assert_eq!(
            unprojected.map(|candidate| candidate.key),
            Some(by_rank[0]),
            "without a projection the pin follows placement rank"
        );

        let mut schedules = ReleaseSchedules::default();
        let mut backfill = Backfill::new(
            now,
            Duration::from_mins(10),
            Duration::from_mins(1),
            &attempts,
            &mut durations,
            &mut schedules,
        );
        assert!(
            place_with_backfill(
                head,
                &mut ops,
                &mut queue,
                &mut workers,
                Some(&mut backfill)
            )
            .is_none()
        );
        assert_eq!(
            queue.headroom(0),
            Some((entry, by_rank[2])),
            "the earliest fit wins, an attempt without history counts until its deadline and equal fits keep placement rank"
        );
    }

    fn resources(cpu_millicores: u64, memory_gib: u64, disk_gib: u64) -> ActionResources {
        ActionResources {
            cpu_millicores,
            memory: Bytes::gib(memory_gib),
            disk: Bytes::gib(disk_gib),
        }
    }

    /// One fleet of 8-core, 32 GiB, 100 GiB-disk workers running attempts whose runtimes are
    /// learned exactly, dispatched at 2 s.
    struct PinFleet {
        ops: Operations,
        queue: OperationQueue,
        workers: WorkerRegistry,
        attempts: crate::Attempts,
        durations: crate::ActionDurations,
        serial: u8,
        /// When placement runs.
        at: Now,
    }

    impl PinFleet {
        fn new(worker_count: u8) -> (Self, Vec<WorkerKey>) {
            Self::sized(&vec![8_000; usize::from(worker_count)])
        }

        /// A fleet of one worker per entry of `cpu_millicores`.
        fn sized(cpu_millicores: &[u64]) -> (Self, Vec<WorkerKey>) {
            let catalog = FleetCatalog::try_new(vec![fleet_props("pool")]).unwrap();
            let mut workers = WorkerRegistry::from_catalog(&catalog).unwrap();
            let keys = (1_u8..)
                .zip(cpu_millicores)
                .map(|(seed, &cpu)| {
                    register_worker(&mut workers, "pool", &format!("i-{seed}"), seed, cpu, 32)
                })
                .collect();
            let fleet = Self {
                ops: Operations::new(),
                queue: OperationQueue::new(catalog.len()).unwrap(),
                workers,
                attempts: crate::Attempts::new(),
                durations: crate::ActionDurations::new(
                    std::num::NonZeroUsize::new(64).unwrap(),
                    gang_config::ActionsConfig::default().history_window,
                ),
                serial: 0,
                at: now(2),
            };
            (fleet, keys)
        }

        /// Runs an attempt on `worker` whose runtime is learned as `runtime_secs`.
        fn run(
            &mut self,
            worker: WorkerKey,
            reservation: ActionResources,
            runtime_secs: u64,
        ) -> gang_types::AttemptId {
            self.serial += 1;
            let name = format!("operations/run-{}", self.serial);
            let target = format!("//pin:run-{}", self.serial);
            let key = admit_reservation(&mut self.ops, &mut self.queue, &name, 10, reservation);
            self.durations
                .record(&target, "Run", runtime_secs * 1_000, now(2).wall);
            let op = self.ops.get_mut(key).unwrap();
            op.target = Some(gang_types::TargetLabel::try_new(target).unwrap());
            op.mnemonic = Some(gang_types::Mnemonic::try_new("Run").unwrap());
            let placed = commit_operation(
                key,
                worker,
                ScanSegment::Head,
                &mut self.ops,
                &mut self.queue,
                &mut self.workers,
            )
            .unwrap();
            let id = gang_types::AttemptId::from_random_bytes([self.serial; 16]);
            self.attempts
                .dispatch(
                    placed,
                    id.clone(),
                    now(2),
                    Duration::from_mins(1),
                    Duration::from_mins(10),
                )
                .unwrap();
            id
        }

        /// Queues an operation admitted at 1 s.
        fn admit(&mut self, priority: i32, reservation: ActionResources) -> QueueKey {
            self.serial += 1;
            let name = format!("operations/queued-{}", self.serial);
            let key =
                admit_reservation(&mut self.ops, &mut self.queue, &name, priority, reservation);
            let op = self.ops.get(key).unwrap();
            QueueKey::new(op.priority, op.seq, key)
        }

        /// Queues an operation whose runtime is learned from enough samples to speculate.
        fn learned(
            &mut self,
            priority: i32,
            reservation: ActionResources,
            runtime_secs: u64,
        ) -> QueueKey {
            let entry = self.admit(priority, reservation);
            let target = format!("//pin:learned-{}", self.serial);
            for _ in 0..gang_config::HeadroomTuning::default()
                .min_backfill_samples
                .get()
            {
                self.durations
                    .record(&target, "Learned", runtime_secs * 1_000, now(2).wall);
            }
            let op = self.ops.get_mut(entry.key).unwrap();
            op.target = Some(gang_types::TargetLabel::try_new(target).unwrap());
            op.mnemonic = Some(gang_types::Mnemonic::try_new("Learned").unwrap());
            entry
        }

        /// Runs placement for `entry` at `self.at`, with backfill.
        fn place(&mut self, entry: QueueKey) -> Option<PlacedAssignment> {
            self.queue.advance_headroom(self.at.tick);
            let mut schedules = ReleaseSchedules::default();
            let mut backfill = Backfill::new(
                self.at,
                Duration::from_mins(10),
                Duration::from_mins(1),
                &self.attempts,
                &mut self.durations,
                &mut schedules,
            );
            place_with_backfill(
                entry.key,
                &mut self.ops,
                &mut self.queue,
                &mut self.workers,
                Some(&mut backfill),
            )
        }

        /// Runs a scan of `target` at `self.at`, with backfill.
        fn scan(&mut self, target: ScanTarget) -> Vec<PlacedAssignment> {
            self.queue.advance_headroom(self.at.tick);
            let mut schedules = ReleaseSchedules::default();
            let mut backfill = Backfill::new(
                self.at,
                Duration::from_mins(10),
                Duration::from_mins(1),
                &self.attempts,
                &mut self.durations,
                &mut schedules,
            );
            let mut out = Vec::new();
            scan_queue(
                target,
                64,
                &mut self.ops,
                &mut self.queue,
                &mut self.workers,
                &mut out,
                Some(&mut backfill),
            );
            out
        }

        /// Queues a head and lets placement pin it; returns the head and its pinned worker.
        fn hold(&mut self, priority: i32, reservation: ActionResources) -> (QueueKey, WorkerKey) {
            let entry = self.admit(priority, reservation);
            assert!(
                self.place(entry).is_none(),
                "the head must not fit any worker now"
            );
            (
                entry,
                self.queue
                    .held_by(0, entry)
                    .expect("the head holds a worker"),
            )
        }
    }

    #[test]
    fn every_aged_head_holds_up_to_the_fleet_limit() {
        let (mut fleet, keys) = PinFleet::new(6);
        for (worker, runtime) in keys.iter().zip([100, 200, 300, 400, 500, 600]) {
            fleet.run(*worker, resources(8_000, 1, 1), runtime);
        }
        let (_, first) = fleet.hold(100, resources(6_000, 1, 1));
        assert_eq!(first, keys[0]);
        let small = fleet.admit(100, resources(1_000, 1, 1));
        let large = fleet.admit(100, resources(6_000, 1, 1));
        let capped = fleet.admit(100, resources(6_000, 1, 1));
        fleet.at = now(31);
        // Each placement ages one more head of the tier, in queue order.
        for entry in [small, large, capped] {
            assert!(fleet.place(entry).is_none());
        }
        assert_eq!(
            [small, large].map(|entry| fleet.queue.held_by(0, entry)),
            [Some(keys[1]), Some(keys[2])],
            "same-tier heads of any size hold their own workers, earliest drain first"
        );
        assert_eq!(
            fleet.queue.held_by(0, capped),
            None,
            "a six-worker fleet holds at most three workers"
        );
    }

    /// An Interactive head holds a worker at 31 s on three busy workers; returns the fleet, the head,
    /// a Gate action that would fit once the worker drains, and the tick the hold started at.
    fn old_enough_hold() -> (PinFleet, Vec<WorkerKey>, QueueKey, QueueKey, Tick) {
        let (mut fleet, keys) = PinFleet::new(3);
        for (worker, runtime) in keys.iter().zip([100, 200, 300]) {
            fleet.run(*worker, resources(8_000, 1, 1), runtime);
        }
        fleet.at = now(31);
        let head = fleet.admit(100, resources(6_000, 1, 1));
        assert!(fleet.place(head).is_none());
        assert!(fleet.queue.held_by(0, head).is_some());
        let gate = fleet.admit(200, resources(1_000, 1, 1));
        (fleet, keys, head, gate, now(31).tick)
    }

    fn admits(fleet: &PinFleet, head: QueueKey, entry: QueueKey) -> bool {
        hold_admits(&fleet.queue, &fleet.workers, 0, head, entry)
    }

    /// A higher tier uses a held worker for one `wait` after the hold started: open a millisecond
    /// before the age reaches `wait`, closed at it, and Gate work is not an exception.
    #[test]
    fn a_hold_admits_a_higher_tier_until_it_is_one_wait_old() {
        let (mut fleet, _, head, gate, started) = old_enough_hold();
        let wait = gang_config::HeadroomTuning::default().wait.get();
        fleet.queue.advance_headroom(
            started
                + wait
                    .checked_sub(Duration::from_millis(1))
                    .expect("wait exceeds a millisecond"),
        );
        assert!(
            admits(&fleet, head, gate),
            "a millisecond younger than wait"
        );
        fleet.queue.advance_headroom(started + wait);
        assert!(!admits(&fleet, head, gate), "exactly one wait old");
        let same_tier = fleet.admit(100, resources(1_000, 1, 1));
        assert!(!admits(&fleet, head, same_tier), "same tier never passes");
    }

    /// A hold that moves keeps its age: the new worker is closed when the old hold would have been.
    #[test]
    fn a_hold_that_moves_keeps_its_age() {
        let (mut fleet, keys, head, gate, started) = old_enough_hold();
        let wait = gang_config::HeadroomTuning::default().wait.get();
        let from = fleet.queue.held_by(0, head).unwrap();
        let to = *keys.iter().rev().find(|&&key| key != from).unwrap();
        fleet
            .queue
            .advance_headroom(started + Duration::from_secs(20));
        fleet.queue.move_headroom(0, head, to, None);
        assert_eq!(fleet.queue.held_by(0, head), Some(to));
        fleet.queue.advance_headroom(
            started
                + wait
                    .checked_sub(Duration::from_millis(1))
                    .expect("wait exceeds a millisecond"),
        );
        assert!(
            admits(&fleet, head, gate),
            "still open at wait - 1 ms after a move"
        );
        fleet.queue.advance_headroom(started + wait);
        assert!(
            !admits(&fleet, head, gate),
            "closed at wait, the move did not restart it"
        );
    }

    /// A hold that is released and taken again starts over: its worker is open for another `wait`.
    #[test]
    fn a_hold_released_and_taken_again_starts_its_age_over() {
        let (mut fleet, _, head, gate, started) = old_enough_hold();
        let wait = gang_config::HeadroomTuning::default().wait.get();
        fleet.queue.advance_headroom(started + wait);
        assert!(!admits(&fleet, head, gate), "closed once a wait old");
        fleet
            .queue
            .clear_headroom(0, head, HeadroomRelease::Capacity);
        fleet.at = now(61);
        assert!(fleet.place(head).is_none());
        assert!(fleet.queue.held_by(0, head).is_some(), "taken again");
        let again = now(61).tick;
        fleet.queue.advance_headroom(
            again
                + wait
                    .checked_sub(Duration::from_millis(1))
                    .expect("wait exceeds a millisecond"),
        );
        assert!(admits(&fleet, head, gate), "open again for a wait");
        fleet.queue.advance_headroom(again + wait);
        assert!(
            !admits(&fleet, head, gate),
            "closed a wait after the new hold"
        );
    }

    /// An aged Gate action that fits only the worker an Interactive head has held for more than a
    /// wait is refused by that hold, which is not a capacity block. It still takes a hold itself, and
    /// with it the lower tier's hold beyond its share.
    #[test]
    fn an_aged_gate_action_behind_an_old_lower_tier_hold_takes_a_hold() {
        let (mut fleet, keys) = PinFleet::new(6);
        fleet.run(keys[0], resources(6_500, 1, 1), 100);
        fleet.run(keys[1], resources(6_500, 1, 1), 200);
        for (worker, runtime) in keys[2..].iter().zip([300, 400, 500, 600]) {
            fleet.run(*worker, resources(8_000, 1, 1), runtime);
        }
        fleet.at = now(31);
        let first = fleet.admit(100, resources(6_000, 1, 1));
        let second = fleet.admit(100, resources(6_000, 1, 1));
        for entry in [first, second] {
            assert!(fleet.place(entry).is_none());
        }
        assert_eq!(
            [first, second].map(|entry| fleet.queue.held_by(0, entry)),
            [Some(keys[0]), Some(keys[1])],
            "two Interactive holds, each on a worker the Gate action below fits"
        );
        let gate = fleet.admit(200, resources(1_000, 1, 1));
        fleet.at = now(70);
        assert!(
            fleet.place(gate).is_none(),
            "the old holds keep Gate off the workers it fits"
        );
        assert!(
            fleet.queue.held_by(0, gate).is_some(),
            "the aged Gate action takes a hold"
        );
        assert_eq!(
            fleet.queue.held_by(0, first),
            Some(keys[0]),
            "Interactive's first hold, within its share, stays"
        );
        assert_eq!(
            fleet.queue.held_by(0, gate),
            Some(keys[1]),
            "Gate takes the worker of the Interactive hold beyond that tier's share"
        );
        assert_eq!(
            fleet.queue.held_by(0, second),
            Some(keys[2]),
            "which moves aside to the earliest-draining unheld worker"
        );
    }

    /// The same Gate action behind a hold within the lower tier's share still waits for it: the hold
    /// is that tier's guarantee, and the Gate action takes a hold on another worker.
    #[test]
    fn an_aged_gate_action_does_not_displace_a_lower_tier_hold_within_its_share() {
        let (mut fleet, keys) = PinFleet::new(3);
        fleet.run(keys[0], resources(6_500, 1, 1), 100);
        fleet.run(keys[1], resources(8_000, 1, 1), 200);
        fleet.run(keys[2], resources(8_000, 1, 1), 300);
        fleet.at = now(31);
        let interactive = fleet.admit(100, resources(6_000, 1, 1));
        assert!(fleet.place(interactive).is_none());
        assert_eq!(fleet.queue.held_by(0, interactive), Some(keys[0]));
        let gate = fleet.admit(200, resources(1_000, 1, 1));
        fleet.at = now(70);
        assert!(fleet.place(gate).is_none());
        assert_eq!(
            fleet.queue.held_by(0, interactive),
            Some(keys[0]),
            "within its share, kept"
        );
        assert!(
            fleet
                .queue
                .held_by(0, gate)
                .is_some_and(|worker| worker != keys[0]),
            "Gate holds another worker"
        );
    }

    #[test]
    fn the_hold_limit_is_two_fifths_of_the_drainable_workers_rounded_up() {
        for (workers, limit) in [
            (1, 1),
            (2, 1),
            (3, 2),
            (4, 2),
            (5, 2),
            (6, 3),
            (12, 5),
            (13, 6),
            (24, 10),
            (50, 20),
        ] {
            let (fleet, _) = PinFleet::new(workers);
            assert_eq!(
                fleet_hold_limit(0, &fleet.workers),
                limit,
                "{workers} drainable workers"
            );
        }
    }

    /// Two of six workers start draining while three heads hold: the limit falls from 3 to 2, and
    /// the youngest hold, the third head's, is the one released; the older two keep their workers.
    #[test]
    fn a_fleet_that_shrinks_from_six_to_four_workers_releases_its_youngest_hold() {
        let (mut fleet, keys) = PinFleet::new(6);
        for (worker, runtime) in keys.iter().zip([100, 200, 300, 400, 500, 600]) {
            fleet.run(*worker, resources(8_000, 1, 1), runtime);
        }
        let (first, _) = fleet.hold(100, resources(6_000, 1, 1));
        let others = [100, 100].map(|priority| fleet.admit(priority, resources(6_000, 1, 1)));
        fleet.at = now(31);
        for entry in others {
            assert!(fleet.place(entry).is_none());
        }
        let heads = [first, others[0], others[1]];
        assert_eq!(
            heads.map(|entry| fleet.queue.held_by(0, entry)),
            [Some(keys[0]), Some(keys[1]), Some(keys[2])],
            "three holds at a limit of three"
        );
        assert!(fleet.workers.set_controller_draining(keys[4], true));
        assert!(fleet.workers.set_controller_draining(keys[5], true));
        assert_eq!(fleet_hold_limit(0, &fleet.workers), 2);
        refresh_headroom(&mut fleet.queue, &fleet.ops, &fleet.workers);
        assert_eq!(
            heads.map(|entry| fleet.queue.held_by(0, entry)),
            [Some(keys[0]), Some(keys[1]), None],
            "the youngest hold gives way to the smaller limit"
        );
    }

    #[test]
    fn a_tier_first_hold_evicts_another_tier_extra_hold() {
        let (mut fleet, keys) = PinFleet::new(6);
        for (worker, runtime) in keys.iter().zip([100, 200, 300, 400, 500, 600]) {
            fleet.run(*worker, resources(8_000, 1, 1), runtime);
        }
        let (first, pinned) = fleet.hold(100, resources(6_000, 1, 1));
        assert_eq!(pinned, keys[0]);
        let extras = [100, 100].map(|priority| fleet.admit(priority, resources(6_000, 1, 1)));
        fleet.at = now(31);
        for entry in extras {
            assert!(fleet.place(entry).is_none());
        }
        assert_eq!(
            extras.map(|entry| fleet.queue.held_by(0, entry)),
            [Some(keys[1]), Some(keys[2])],
            "Interactive fills the six-worker fleet's three hold slots"
        );
        let background = fleet.admit(10, resources(6_000, 1, 1));
        assert!(fleet.place(background).is_none());
        assert_eq!(
            fleet.queue.held_by(0, background),
            Some(keys[2]),
            "Background's first hold evicts Interactive's youngest extra hold and pins its worker"
        );
        assert_eq!(fleet.queue.held_by(0, extras[1]), None);
        assert_eq!(fleet.queue.held_by(0, extras[0]), Some(keys[1]));

        let op = fleet.ops.get(first.key).unwrap();
        assert!(
            fleet
                .queue
                .dequeue(first.key, op.candidates, op.priority, op.seq)
        );
        assert!(fleet.place(extras[1]).is_none());
        assert_eq!(
            fleet.queue.held_by(0, extras[1]),
            Some(keys[0]),
            "the evicted head keeps its queue age and takes the next free hold"
        );
    }

    #[test]
    fn a_hung_attempt_loses_the_pin_to_an_honest_drain() {
        let (mut fleet, keys) = PinFleet::new(2);
        fleet.run(keys[0], resources(6_000, 1, 1), 60);
        fleet.run(keys[1], resources(6_000, 1, 1), 500);
        // At 302 s the 60 s attempt on `keys[0]` has run 300 s, 234.465 s past its p99 bound, so
        // it is expected to run as long again: until 536.465 s, after the 502 s honest drain.
        fleet.at = now(302);
        let (_, pinned) = fleet.hold(200, resources(6_000, 1, 1));
        assert_eq!(pinned, keys[1]);
    }

    #[test]
    fn a_hung_attempt_releases_no_later_than_its_deadline() {
        let (mut fleet, keys) = PinFleet::new(1);
        fleet.run(keys[0], resources(6_000, 1, 1), 60);
        let head = fleet.admit(200, resources(6_000, 1, 1));
        let record = fleet.workers.get(keys[0]).unwrap();
        let mut schedules = ReleaseSchedules::default();
        let projected = Backfill::new(
            now(550),
            Duration::from_mins(10),
            Duration::from_mins(1),
            &fleet.attempts,
            &mut fleet.durations,
            &mut schedules,
        )
        .projected_start(&fleet.ops, head, keys[0], record);
        assert_eq!(
            projected,
            Some(ProjectedFit {
                at: now(602).tick,
                firm: None,
            }),
            "the attempt is killed at its deadline, 600 s after its 2 s dispatch"
        );
    }

    #[test]
    fn speculation_tries_every_held_worker() {
        let (mut fleet, keys) = PinFleet::new(3);
        fleet.run(keys[0], resources(6_000, 1, 1), 10);
        fleet.run(keys[1], resources(6_000, 1, 1), 300);
        fleet.run(keys[2], resources(8_000, 1, 1), 500);
        let (_, first) = fleet.hold(200, resources(6_000, 1, 1));
        assert_eq!(first, keys[0]);
        let second = fleet.admit(100, resources(6_000, 1, 1));
        fleet.queue.hold_headroom(0, second, keys[1], None);
        // The fill's 32.767 s p99 ends after the first hold's 12 s shadow but before the second's
        // 302 s one.
        let fill = fleet.learned(10, resources(1_000, 1, 1), 30);
        let placed = fleet
            .place(fill)
            .expect("a lease on the second held worker");
        assert_eq!(placed.worker, keys[1]);
        assert_eq!(
            placed.backfill,
            Some(BackfillKind::Speculative {
                shadow: now(302).tick,
                holder: second.key,
            })
        );
    }

    #[test]
    fn memory_disk_and_slots_each_decide_the_pin() {
        let cases = [
            // (`a` runs, `b` runs, head): `a` frees CPU first but the named dimension last.
            (
                "memory",
                [(resources(6_000, 1, 1), 100), (resources(500, 24, 1), 500)],
                (resources(6_000, 24, 1), 300),
                resources(6_000, 24, 1),
            ),
            (
                "disk",
                [(resources(6_000, 1, 1), 100), (resources(500, 1, 80), 500)],
                (resources(6_000, 1, 80), 300),
                resources(6_000, 1, 30),
            ),
            (
                "slots",
                [(resources(100, 1, 1), 100), (resources(100, 1, 1), 500)],
                (resources(6_000, 1, 1), 50),
                resources(6_000, 1, 1),
            ),
        ];
        for (dimension, a_runs, b_run, head) in cases {
            let (mut fleet, keys) = PinFleet::new(2);
            let (a, b) = (keys[0], keys[1]);
            // Two attempts fill `a`'s two slots, so its slots free only at 100 s.
            fleet.workers.get_mut(a).unwrap().max_inflight = NonZeroU32::new(2);
            for (reservation, runtime) in a_runs {
                fleet.run(a, reservation, runtime);
            }
            let (reservation, runtime) = b_run;
            fleet.run(b, reservation, runtime);
            let (_, pinned) = fleet.hold(200, head);
            assert_eq!(
                pinned, b,
                "{dimension} frees on `b` first, though `a` frees CPU sooner"
            );
        }
    }

    /// A Gate head leaves a lower tier's hold within that tier's share alone and pins the next
    /// earliest free worker: with two hold slots, Gate and Interactive have one each.
    #[test]
    fn gate_pin_leaves_an_in_share_hold_alone() {
        let (mut fleet, keys) = PinFleet::new(3);
        for (worker, runtime) in keys.iter().zip([100, 300, 500]) {
            fleet.run(*worker, resources(6_000, 1, 1), runtime);
        }
        let (interactive, held) = fleet.hold(100, resources(6_000, 1, 1));
        assert_eq!(
            held, keys[0],
            "the Interactive head pins the earliest drain"
        );
        let (gate, pinned) = fleet.hold(200, resources(6_000, 1, 1));
        assert_eq!(
            pinned, keys[1],
            "the Interactive hold is within its share, so Gate takes the next free drain"
        );
        assert_eq!(fleet.queue.held_by(0, gate), Some(keys[1]));
        assert_eq!(fleet.queue.held_by(0, interactive), Some(keys[0]));
        let events =
            fleet.queue.take_headroom_events()[qos::PriorityTier::Interactive.dispatch_index()];
        assert_eq!((events.displaced, events.repinned), (0, 0));
    }

    /// Gate preempts only borrowed capacity: of two Interactive holds where Interactive's share is
    /// one, Gate cannot take the in-share hold's earlier drain but takes the beyond-share one's,
    /// and that hold moves to a free worker.
    #[test]
    fn gate_preempts_only_holds_beyond_their_tier_share() {
        let (mut fleet, keys) = PinFleet::new(6);
        for (worker, runtime) in keys.iter().zip([100, 200, 300, 400, 500, 600]) {
            fleet.run(*worker, resources(8_000, 1, 1), runtime);
        }
        let (first, pinned) = fleet.hold(100, resources(6_000, 1, 1));
        assert_eq!(pinned, keys[0]);
        let borrowed = fleet.admit(100, resources(6_000, 1, 1));
        fleet.at = now(31);
        assert!(fleet.place(borrowed).is_none());
        assert_eq!(fleet.queue.held_by(0, borrowed), Some(keys[1]));
        let gate = fleet.admit(200, resources(6_000, 1, 1));
        assert!(fleet.place(gate).is_none());
        assert_eq!(
            [gate, first, borrowed].map(|entry| fleet.queue.held_by(0, entry)),
            [Some(keys[1]), Some(keys[0]), Some(keys[2])],
            "with three slots Gate's share is two and Interactive's one: Gate takes the borrowed \
             hold's drain, not the in-share one's earlier drain"
        );
    }

    /// At the limit, a Gate head evicts the hold [`hold_room`] chose, the youngest hold of the
    /// tier over its share, and pins that hold's worker: the Interactive tier's first is within
    /// its share, so Gate does not take its earlier drain.
    #[test]
    fn gate_eviction_keeps_the_tier_first_hold() {
        let (mut fleet, keys) = PinFleet::new(6);
        for (worker, runtime) in keys.iter().zip([100, 200, 300, 400, 500, 600]) {
            fleet.run(*worker, resources(8_000, 1, 1), runtime);
        }
        let (_, first) = fleet.hold(200, resources(6_000, 1, 1));
        assert_eq!(first, keys[0]);
        let interactive = [100, 100].map(|priority| fleet.admit(priority, resources(6_000, 1, 1)));
        fleet.at = now(31);
        for entry in interactive {
            assert!(fleet.place(entry).is_none());
        }
        assert_eq!(
            interactive.map(|entry| fleet.queue.held_by(0, entry)),
            [Some(keys[1]), Some(keys[2])]
        );
        let gate = fleet.admit(200, resources(6_000, 1, 1));
        assert!(fleet.place(gate).is_none());
        assert_eq!(
            fleet.queue.held_by(0, gate),
            Some(keys[2]),
            "the Gate head pins the evicted hold's drain; the earlier one is Interactive's own"
        );
        assert_eq!(
            fleet.queue.held_by(0, interactive[1]),
            None,
            "the youngest Interactive hold, beyond its share of one, gives way"
        );
        assert_eq!(
            fleet.queue.held_by(0, interactive[0]),
            Some(keys[1]),
            "the Interactive tier's first keeps its worker"
        );
    }

    /// A pin with a firm drain stays put while another worker is only guessed to free now.
    #[test]
    fn a_firm_pin_ignores_a_due_now_guess() {
        let (mut fleet, keys) = PinFleet::new(3);
        for (worker, runtime) in keys.iter().zip([420, 200, 900]) {
            fleet.run(*worker, resources(8_000, 1, 1), runtime);
        }
        fleet.workers.set_disk_hold(keys[1]);
        let (head, pinned) = fleet.hold(200, resources(6_000, 1, 1));
        assert_eq!(
            pinned, keys[0],
            "a disk hold keeps `keys[1]` out of the first pin"
        );
        let _ = fleet.workers.on_keepalive(keys[1], now(230), None, None);
        fleet.at = now(230);
        assert!(fleet.scan(ScanTarget::Fleet(0)).is_empty());
        assert_eq!(
            fleet.queue.held_by(0, head),
            Some(keys[0]),
            "`keys[1]` is 28 s past its 200 s mean, due now only by guess; `keys[0]` drains firmly at 422 s"
        );
    }

    /// Re-planning gives the older head the younger's worker. The younger, too large for the
    /// older head's worker, moves to its best unheld fit instead, or without one loses its hold.
    #[test]
    fn a_younger_hold_that_cannot_drain_the_older_pin_repicks() {
        for spare_cpu in [16_000, 8_000] {
            let (mut fleet, keys) = PinFleet::sized(&[8_000, 16_000, spare_cpu]);
            for (worker, (cpu, runtime)) in
                keys.iter()
                    .zip([(8_000, 60), (16_000, 200), (spare_cpu, 400)])
            {
                fleet.run(*worker, resources(cpu, 1, 1), runtime);
            }
            let older = fleet.admit(100, resources(6_000, 1, 1));
            let younger = fleet.admit(100, resources(12_000, 1, 1));
            fleet.at = now(31);
            for entry in [older, younger] {
                assert!(fleet.place(entry).is_none());
            }
            assert_eq!(
                [older, younger].map(|entry| fleet.queue.held_by(0, entry)),
                [Some(keys[0]), Some(keys[1])]
            );
            // At 190 s the 60 s attempt on `keys[0]` is a guess; `keys[1]` drains firmly at 202 s.
            fleet.at = now(190);
            assert!(fleet.scan(ScanTarget::Fleet(0)).is_empty());
            let spare = spare_cpu == 16_000;
            assert_eq!(
                [older, younger].map(|entry| fleet.queue.held_by(0, entry)),
                [Some(keys[1]), spare.then_some(keys[2])],
                "the 12-core younger head cannot drain the 8-core `keys[0]` (spare: {spare})"
            );
            let events =
                fleet.queue.take_headroom_events()[qos::PriorityTier::Interactive.dispatch_index()];
            assert_eq!(
                (events.compressed, events.displaced),
                (0, u64::from(!spare)),
                "no swap onto a worker the younger head cannot drain (spare: {spare})"
            );
        }
    }

    /// An Interactive head that outranks its tier's first hold takes the tier's guaranteed slot
    /// at the limit; the holder it outranks becomes the extra that gives way.
    #[test]
    fn a_higher_priority_head_takes_its_tier_first_hold() {
        let (mut fleet, keys) = PinFleet::new(3);
        for (worker, runtime) in keys.iter().zip([100, 200, 300]) {
            fleet.run(*worker, resources(8_000, 1, 1), runtime);
        }
        let (_, gate_pin) = fleet.hold(200, resources(6_000, 1, 1));
        assert_eq!(gate_pin, keys[0]);
        let lower = fleet.admit(100, resources(6_000, 1, 1));
        fleet.at = now(31);
        assert!(fleet.place(lower).is_none());
        assert_eq!(fleet.queue.held_by(0, lower), Some(keys[1]));
        let higher = fleet.admit(150, resources(6_000, 1, 1));
        assert!(fleet.place(higher).is_none());
        assert_eq!(
            [higher, lower].map(|entry| fleet.queue.held_by(0, entry)),
            [Some(keys[1]), None],
            "the two-hold limit keeps one Interactive hold, the first-ranked head's"
        );
    }

    /// Hold slots follow the dispatch weights (Gate 10, Interactive 3, Background 1) among the
    /// tiers with demand: at least one each while the limit allows, the rest by largest remainder
    /// with ties to the higher tier, always adding up to the limit.
    #[test]
    fn hold_slots_follow_the_dispatch_weights() {
        let cases: [(usize, [bool; 3], [usize; 3]); 9] = [
            (12, [true, true, true], [9, 2, 1]),
            (12, [true, true, false], [9, 3, 0]),
            (12, [true, false, false], [12, 0, 0]),
            (12, [false, true, true], [0, 9, 3]),
            (4, [false, true, true], [0, 3, 1]),
            (3, [true, true, false], [2, 1, 0]),
            (3, [true, true, true], [1, 1, 1]),
            (2, [true, true, true], [1, 1, 0]),
            (1, [true, true, false], [1, 0, 0]),
        ];
        for (limit, demand, expected) in cases {
            let shares = hold_shares(limit, demand);
            assert_eq!(shares, expected, "{limit} slots among {demand:?}");
            assert_eq!(
                shares.iter().sum::<usize>(),
                limit,
                "{limit} slots among {demand:?}"
            );
        }
    }

    /// EASY: the tier's hold goes to its first aged action that fits no worker, not to its queue
    /// front. Interactive's front, a 1-core compile, fits the worker with a free core; the aged
    /// 6-core test behind it fits none and takes the tier's guaranteed hold.
    #[test]
    fn the_tier_hold_goes_to_its_first_action_that_fits_nowhere() {
        let (mut fleet, keys) = PinFleet::new(6);
        fleet.run(keys[0], resources(8_000, 1, 1), 100);
        fleet.run(keys[1], resources(7_000, 1, 1), 300);
        fleet.run(keys[2], resources(8_000, 1, 1), 200);
        fleet.run(keys[3], resources(8_000, 1, 1), 400);
        fleet.run(keys[4], resources(8_000, 1, 1), 500);
        fleet.run(keys[5], resources(8_000, 1, 1), 600);
        let (_, gate_pin) = fleet.hold(200, resources(6_000, 1, 1));
        assert_eq!(gate_pin, keys[0]);
        let compile = fleet.admit(100, resources(1_000, 1, 1));
        let test = fleet.admit(100, resources(6_000, 1, 1));
        fleet.at = now(31);
        let placed = fleet.scan(ScanTarget::Fleet(0));
        assert_eq!(
            placed
                .iter()
                .map(|assignment| assignment.operation)
                .collect::<Vec<_>>(),
            [compile.key],
            "the front fits and is placed"
        );
        assert_eq!(
            fleet.queue.held_by(0, test),
            Some(keys[2]),
            "the aged test behind it fits no worker and holds the earliest free drain"
        );
    }

    /// Re-planning gives the older Interactive head the worker that freed under the younger's
    /// hold, and the older dispatches there. The younger's hold returns to that worker before the
    /// tier scan goes on, so a Background action with tier credit cannot take the room the younger
    /// head needs there: the younger head starts in it.
    #[test]
    fn a_displaced_hold_returns_before_lower_tiers_scan() {
        let (mut fleet, keys) = PinFleet::new(6);
        fleet.run(keys[0], resources(8_000, 1, 1), 100);
        let freed = fleet.run(keys[1], resources(8_000, 1, 1), 200);
        fleet.run(keys[2], resources(8_000, 1, 1), 900);
        fleet.run(keys[3], resources(8_000, 1, 1), 950);
        fleet.run(keys[4], resources(8_000, 1, 1), 960);
        fleet.run(keys[5], resources(8_000, 1, 1), 970);
        let older = fleet.admit(100, resources(4_000, 1, 1));
        let younger = fleet.admit(100, resources(4_000, 1, 1));
        let background = fleet.admit(10, resources(4_000, 1, 1));
        fleet.at = now(31);
        assert!(fleet.scan(ScanTarget::Fleet(0)).is_empty());
        assert_eq!(
            [older, younger].map(|entry| fleet.queue.held_by(0, entry)),
            [Some(keys[0]), Some(keys[1])]
        );
        // The younger head's worker frees early, and Interactive has one dispatch credit left.
        let attempt = fleet.attempts.lookup_id(&freed).unwrap();
        let reservation = fleet.attempts.get(attempt).unwrap().reservation;
        fleet
            .workers
            .on_attempt_aborted(
                keys[1],
                reservation,
                qos::PriorityTier::Background,
                false,
                0,
            )
            .unwrap();
        for _ in 1..qos::PriorityTier::Interactive.dispatch_weight() {
            fleet.queue.record_dispatch(0, 100);
        }
        fleet.at = now(40);
        let placed = fleet.scan(ScanTarget::Fleet(0));
        let started: Vec<_> = placed
            .iter()
            .map(|assignment| (assignment.operation, assignment.worker))
            .collect();
        assert_eq!(
            started,
            [(older.key, keys[1]), (younger.key, keys[1])],
            "the older head starts on the freed worker and the younger takes the room left there, \
             not the Background action"
        );
        assert!(
            fleet.queue.held_by(0, background).is_some(),
            "Background keeps waiting"
        );
    }

    /// As above, but the older head's own worker is too small for the younger, and so is every
    /// other: re-planning cannot move the younger's hold, so it parks it. Once the older
    /// dispatches, that hold still returns to the room left on the freed worker before the tier
    /// scan, so Background cannot take it.
    #[test]
    fn a_hold_displaced_with_nowhere_to_go_returns_before_lower_tiers_scan() {
        let (mut fleet, keys) = PinFleet::sized(&[3_000, 8_000, 3_000, 3_000, 3_000, 3_000]);
        fleet.run(keys[0], resources(3_000, 1, 1), 100);
        let freed = fleet.run(keys[1], resources(8_000, 1, 1), 200);
        fleet.run(keys[2], resources(3_000, 1, 1), 900);
        fleet.run(keys[3], resources(3_000, 1, 1), 950);
        fleet.run(keys[4], resources(3_000, 1, 1), 960);
        fleet.run(keys[5], resources(3_000, 1, 1), 970);
        let older = fleet.admit(100, resources(2_000, 1, 1));
        let younger = fleet.admit(100, resources(4_000, 1, 1));
        let background = fleet.admit(10, resources(4_000, 1, 1));
        fleet.at = now(31);
        assert!(fleet.scan(ScanTarget::Fleet(0)).is_empty());
        assert_eq!(
            [older, younger].map(|entry| fleet.queue.held_by(0, entry)),
            [Some(keys[0]), Some(keys[1])]
        );
        let attempt = fleet.attempts.lookup_id(&freed).unwrap();
        let reservation = fleet.attempts.get(attempt).unwrap().reservation;
        fleet
            .workers
            .on_attempt_aborted(
                keys[1],
                reservation,
                qos::PriorityTier::Background,
                false,
                0,
            )
            .unwrap();
        for _ in 1..qos::PriorityTier::Interactive.dispatch_weight() {
            fleet.queue.record_dispatch(0, 100);
        }
        fleet.at = now(40);
        let placed = fleet.scan(ScanTarget::Fleet(0));
        let started: Vec<_> = placed
            .iter()
            .map(|assignment| (assignment.operation, assignment.worker))
            .collect();
        assert_eq!(
            started,
            [(older.key, keys[1]), (younger.key, keys[1])],
            "the younger's hold returns to the room left on the freed worker, so the younger \
             starts there, not the Background action"
        );
        assert!(
            fleet
                .ops
                .get(background.key)
                .is_some_and(|op| op.stage == OperationStage::Queued),
            "Background keeps waiting"
        );
    }

    /// A worker-driven scan with no event since the last re-plan leaves the holds where they are;
    /// capacity released on the fleet re-plans them.
    #[test]
    fn a_worker_scan_without_an_event_does_not_replan() {
        let (mut fleet, keys) = PinFleet::new(3);
        fleet.run(keys[0], resources(8_000, 1, 1), 100);
        fleet.run(keys[1], resources(8_000, 1, 1), 900);
        for _ in 0..2 {
            fleet.run(keys[2], resources(4_000, 1, 1), 400);
        }
        let (head, pinned) = fleet.hold(200, resources(6_000, 1, 1));
        assert_eq!(pinned, keys[0]);
        fleet.at = now(3);
        assert!(fleet.scan(ScanTarget::Fleet(0)).is_empty());
        // A pin on a later drain that only a re-plan would correct.
        fleet
            .queue
            .move_headroom(0, head, keys[1], Some(now(902).tick));
        fleet.at = now(4);
        assert!(fleet.scan(ScanTarget::Worker(keys[2])).is_empty());
        assert_eq!(
            fleet.queue.held_by(0, head),
            Some(keys[1]),
            "nothing happened since the last re-plan"
        );
        fleet
            .workers
            .on_attempt_aborted(
                keys[2],
                resources(4_000, 1, 1),
                qos::PriorityTier::Background,
                false,
                0,
            )
            .unwrap();
        assert!(fleet.scan(ScanTarget::Worker(keys[2])).is_empty());
        assert_eq!(
            fleet.queue.held_by(0, head),
            Some(keys[0]),
            "released capacity re-plans the holds"
        );
    }

    /// A Gate head displaces a lower tier's beyond-share hold in re-planning only with dispatch
    /// credit, like any new Gate hold.
    #[test]
    fn gate_replan_displaces_only_with_credit() {
        for credited in [false, true] {
            let (mut fleet, keys) = PinFleet::new(6);
            for (worker, runtime) in keys.iter().zip([60, 200, 250, 400, 500, 600]) {
                fleet.run(*worker, resources(8_000, 1, 1), runtime);
            }
            let (gate, pinned) = fleet.hold(200, resources(6_000, 1, 1));
            assert_eq!(pinned, keys[0]);
            let interactive =
                [100, 100].map(|priority| fleet.admit(priority, resources(6_000, 1, 1)));
            fleet.at = now(31);
            for entry in interactive {
                assert!(fleet.place(entry).is_none());
            }
            assert_eq!(
                interactive.map(|entry| fleet.queue.held_by(0, entry)),
                [Some(keys[1]), Some(keys[2])]
            );
            if !credited {
                for _ in 0..qos::PriorityTier::Gate.dispatch_weight() {
                    fleet.queue.record_dispatch(0, 200);
                }
            }
            // At 190 s Gate's 60 s blocker is a guess; the beyond-share Interactive hold's worker
            // drains firmly at 252 s, the in-share one's at 202 s.
            fleet.at = now(190);
            assert!(fleet.scan(ScanTarget::Fleet(0)).is_empty());
            let expected = if credited {
                [Some(keys[2]), Some(keys[1]), Some(keys[0])]
            } else {
                [Some(keys[0]), Some(keys[1]), Some(keys[2])]
            };
            assert_eq!(
                [gate, interactive[0], interactive[1]].map(|entry| fleet.queue.held_by(0, entry)),
                expected,
                "credited: {credited}"
            );
        }
    }

    #[test]
    fn projected_start_counts_learned_runtime_from_acceptance() {
        let (mut fleet, keys) = PinFleet::new(1);
        let id = fleet.run(keys[0], resources(6_000, 1, 1), 100);
        let _ = fleet.attempts.on_accept(&id, now(5), &fleet.ops);
        let head = admit_reservation(
            &mut fleet.ops,
            &mut fleet.queue,
            "operations/head",
            200,
            resources(6_000, 1, 1),
        );
        let op = fleet.ops.get(head).unwrap();
        let entry = QueueKey::new(op.priority, op.seq, head);
        let worker = keys[0];
        let record = fleet.workers.get(worker).unwrap();
        let mut project = |at| {
            let mut schedules = ReleaseSchedules::default();
            Backfill::new(
                now(at),
                Duration::from_mins(10),
                Duration::from_mins(1),
                &fleet.attempts,
                &mut fleet.durations,
                &mut schedules,
            )
            .projected_start(&fleet.ops, entry, worker, record)
        };
        assert_eq!(
            project(7),
            Some(ProjectedFit {
                at: now(105).tick,
                firm: Some(now(105).tick),
            }),
            "accepted at 5 s plus the 100 s mean"
        );
        assert_eq!(
            project(110),
            Some(ProjectedFit {
                at: now(110).tick,
                firm: None,
            }),
            "within a horizon past its mean the attempt is due now, and backs no shadow"
        );
        assert_eq!(
            project(200),
            Some(ProjectedFit {
                at: now(5).tick + Duration::from_millis(258_929),
                firm: None,
            }),
            "past its 131,071 ms p99 bound, it runs as long again as its 63,929 ms overrun"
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
                    .is_ok()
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
                .commit_assignment(
                    worker,
                    occupied,
                    qos::PriorityTier::Background,
                    false,
                    occupied.cpu_millicores,
                )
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
                    .commit_assignment(
                        worker,
                        occupied,
                        qos::PriorityTier::Background,
                        false,
                        occupied.cpu_millicores,
                    )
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
                    .is_ok()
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
            .commit_assignment(
                third,
                fleet.occupied,
                qos::PriorityTier::Background,
                false,
                fleet.occupied.cpu_millicores,
            )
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
        assert!(
            stream
                .operations
                .mark_running(interactive, &mut stream.queue)
        );
        assert!(
            stream
                .operations
                .complete(interactive, &mut stream.queue)
                .is_ok()
        );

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

    struct HeldSingleton {
        operations: Operations,
        queue: OperationQueue,
        workers: WorkerRegistry,
        worker: WorkerKey,
        head: OperationKey,
        peer: OperationKey,
    }

    impl HeldSingleton {
        /// The fleet's one drainable worker, held by an Interactive head, while a same-tier peer
        /// that lost its attempt on that worker requeues ahead of the head. `paused` more workers
        /// register in the fleet but cannot drain.
        fn new(paused: u8) -> Self {
            let catalog = two_fleet_catalog();
            let mut workers = WorkerRegistry::from_catalog(&catalog).expect("workers");
            let worker = register_worker(&mut workers, "preferred", "singleton", 1, 8_000, 8);
            for seed in 2..paused.saturating_add(2) {
                let instance = format!("paused-{seed}");
                let idle = register_worker(&mut workers, "preferred", &instance, seed, 8_000, 8);
                assert!(workers.set_paused(idle, true));
            }
            let occupied = ActionResources {
                cpu_millicores: 4_000,
                memory: Bytes::gib(4),
                disk: Bytes::gib(1),
            };
            workers
                .commit_assignment(
                    worker,
                    occupied,
                    qos::PriorityTier::Background,
                    false,
                    occupied.cpu_millicores,
                )
                .expect("busy");
            let mut operations = Operations::new();
            let mut queue = OperationQueue::new(catalog.len()).expect("queue");
            let peer = admit_op(
                &mut operations,
                &mut queue,
                "operations/peer",
                &[0],
                100,
                2_000,
                2,
            );
            let running = place_operation(peer, &mut operations, &mut queue, &mut workers)
                .expect("peer runs before the head arrives");
            let head = admit_op(
                &mut operations,
                &mut queue,
                "operations/head",
                &[0],
                100,
                8_000,
                8,
            );
            assert!(place_operation(head, &mut operations, &mut queue, &mut workers).is_none());
            workers
                .on_attempt_aborted(
                    worker,
                    running.reservation,
                    qos::PriorityTier::Interactive,
                    running.guaranteed,
                    running.assign_seq,
                )
                .expect("peer lost");
            assert!(
                operations.requeue(peer, now(0), &mut queue),
                "the lost peer requeues ahead of the head"
            );
            let fleet = Self {
                operations,
                queue,
                workers,
                worker,
                head,
                peer,
            };
            assert_eq!(fleet.hold(), Some((head, worker)));
            fleet
        }

        fn admit(&mut self, name: &str, priority: i32) -> OperationKey {
            admit_op(
                &mut self.operations,
                &mut self.queue,
                name,
                &[0],
                priority,
                1_000,
                1,
            )
        }

        /// Spends the holder's tier credit; call it after queueing the work that keeps credit.
        fn spend_holder_credit(&mut self) {
            for _ in 0..qos::PriorityTier::Interactive.dispatch_weight() {
                self.queue.record_dispatch(0, 100);
            }
            assert!(
                !self.queue.allows_dispatch_on_fleet(0, 100),
                "the holder spent its tier credit"
            );
        }

        fn hold(&self) -> Option<(OperationKey, WorkerKey)> {
            self.queue.headroom(0).map(|(head, at)| (head.key, at))
        }

        fn scan(&mut self) -> Vec<OperationKey> {
            let mut out = Vec::new();
            scan_queue_for_worker(
                self.worker,
                20,
                &mut self.operations,
                &mut self.queue,
                &mut self.workers,
                &mut out,
            );
            out.iter().map(|assignment| assignment.operation).collect()
        }
    }

    #[test]
    fn singleton_hold_never_yields_to_same_tier_work() {
        let mut fleet = HeldSingleton::new(0);
        let gate = fleet.admit("operations/gate", 200);
        for _ in 1..qos::PriorityTier::Gate.dispatch_weight() {
            fleet.queue.record_dispatch(0, 200);
        }
        fleet.spend_holder_credit();
        assert!(
            fleet.queue.allows_dispatch_on_fleet(0, 200),
            "Gate keeps its last credit"
        );

        assert_eq!(
            fleet.scan(),
            [gate],
            "Gate passes the hold; the credit it refreshes belongs to the holder, not its peer"
        );
        assert_eq!(fleet.hold(), Some((fleet.head, fleet.worker)));
    }

    #[test]
    fn singleton_hold_stays_through_a_lower_tier_yield() {
        let mut fleet = HeldSingleton::new(0);
        let background = fleet.admit("operations/background", 0);
        fleet.spend_holder_credit();
        assert!(
            fleet.queue.allows_dispatch_on_fleet(0, 0),
            "Background keeps its credit"
        );

        assert_eq!(
            fleet.scan(),
            [background],
            "the hold yields to credited Background work, never to the holder's peer"
        );
        assert_eq!(fleet.hold(), Some((fleet.head, fleet.worker)));
        assert!(
            fleet.queue.allows_dispatch_on_fleet(0, 100),
            "the yield completed the credit round"
        );
        assert!(
            fleet.scan().is_empty(),
            "with fresh credits the peer still cannot take the worker the head holds"
        );
        assert_eq!(fleet.hold(), Some((fleet.head, fleet.worker)));
        for queued in [fleet.head, fleet.peer] {
            assert_eq!(
                fleet.operations.get(queued).expect("queued").stage,
                OperationStage::Queued
            );
        }
    }

    #[test]
    fn a_hold_yield_never_hands_the_worker_to_a_pin_it_does_not_serve() {
        let mut fleet = HeldSingleton::new(0);
        let mut new = new_operation("operations/pinned-background", &[0], 0, 1_000, 1);
        new.environment = "host:new".parse().expect("identity");
        let pinned = admit_new(&mut fleet.operations, &mut fleet.queue, new);
        fleet.spend_holder_credit();
        assert!(
            fleet.queue.allows_dispatch_on_fleet(0, 0),
            "Background keeps its credit, so an unpinned peer would pass the hold"
        );

        assert!(
            fleet.scan().is_empty(),
            "the held worker reports no identity, so the pin never reaches it"
        );
        assert_eq!(
            fleet.operations.get(pinned).expect("pinned").stage,
            OperationStage::Queued
        );
        assert_eq!(fleet.hold(), Some((fleet.head, fleet.worker)));
    }

    #[test]
    fn a_fleet_with_one_drainable_worker_is_a_singleton() {
        let mut fleet = HeldSingleton::new(1);
        assert_eq!(fleet_hold_limit(0, &fleet.workers), 1);
        let background = fleet.admit("operations/background", 0);
        fleet.spend_holder_credit();

        assert_eq!(
            fleet.scan().first(),
            Some(&background),
            "a paused worker cannot drain, so the hold yields as on a one-worker fleet"
        );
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
            assert!(operations.complete(background, &mut queue).is_ok());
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

    /// `workers` workers on the preferred fleet with 1,500 m free each, because each runs a
    /// 2,500 m occupier of a 4,000 m worker.
    fn occupied_stream(workers: u8) -> TierStream {
        let catalog = two_fleet_catalog();
        let mut stream = TierStream {
            operations: Operations::new(),
            queue: OperationQueue::new(catalog.len()).expect("queue"),
            workers: WorkerRegistry::from_catalog(&catalog).expect("workers"),
            running: Vec::new(),
            serial: 0,
        };
        for seed in 1..=workers {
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
        stream
    }

    /// Two workers with 1,500 m free each, `blocked` interactive actions that fit neither, and a
    /// small action queued behind them.
    fn blocked_prefix(blocked: usize) -> (TierStream, Vec<OperationKey>, OperationKey) {
        let mut stream = occupied_stream(2);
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
        let mut stream = occupied_stream(1);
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
        let mut stream = occupied_stream(1);
        // Two actions no worker could ever run, then one that fits an empty worker and so could
        // be held for.
        for index in 0..2 {
            stream.enqueue_sized(&format!("never-fits-{index}"), 100, 10_000);
        }
        let candidate = stream.enqueue_sized("would-hold", 100, 3_000);
        (stream, candidate)
    }

    #[test]
    fn the_resume_segment_holds_for_the_candidate_the_head_segment_would() {
        let (mut stream, candidate) = hold_candidate_behind_unplaceable_heads();
        assert!(fleet_scan(&mut stream, 2).is_empty());

        let (mut control, control_candidate) = hold_candidate_behind_unplaceable_heads();
        assert!(fleet_scan(&mut control, 8).is_empty());

        let held = |stream: &TierStream, candidate| {
            stream.queue.headroom(0).map(|(head, _)| head.key) == Some(candidate)
        };
        assert!(
            held(&control, control_candidate),
            "the head segment holds for the first feasible blocked action of its tier"
        );
        assert!(
            held(&stream, candidate),
            "the resume segment holds for it as well: its position never changes the rules"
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

    fn oldest_by_reason(
        stream: &TierStream,
        tier: qos::PriorityTier,
    ) -> BTreeMap<&'static str, OldestQueued> {
        stream
            .queue
            .pending_cells()
            .filter(|(cell_tier, _, count, _)| *cell_tier == tier && *count > 0)
            .map(|(_, reason, _, oldest)| (reason, oldest))
            .collect()
    }

    #[test]
    fn the_oldest_queued_tick_is_exact_or_unknown_and_repaired_by_a_walk() {
        let (mut stream, _, _) = blocked_prefix(0);
        let aged: Vec<_> = [(0, 30), (1, 1), (2, 10)]
            .into_iter()
            .map(|(index, at)| {
                let key = admit_op_at(
                    &mut stream.operations,
                    &mut stream.queue,
                    &format!("operations/aged-{index}"),
                    &[0],
                    100,
                    3_000,
                    1,
                    at,
                );
                (key, at)
            })
            .collect();
        fleet_scan(&mut stream, 8);
        let interactive = qos::PriorityTier::Interactive;
        let reason = |stream: &TierStream, key| {
            let op = stream.operations.get(key).expect("queued");
            Block::LABELS[stream.queue.pending_block(op).expect("blocked").index()]
        };
        let shared = reason(&stream, aged[0].0);
        assert!(
            aged.iter().all(|(key, _)| reason(&stream, *key) == shared),
            "the scan blocked all three for one reason"
        );
        assert_eq!(
            oldest_by_reason(&stream, interactive)[shared],
            OldestQueued::Since(now(1).tick),
            "the oldest of the cell, whichever was admitted first"
        );

        // The oldest leaves: the cell must not keep reporting its age.
        let oldest = aged[1].0;
        assert!(
            stream
                .operations
                .cancel(oldest, &mut stream.queue)
                .is_some()
        );
        assert_eq!(
            oldest_by_reason(&stream, interactive)[shared],
            OldestQueued::Unknown
        );
        assert!(stream.queue.pending_oldest_unknown());

        stream.queue.repair_pending_oldest(&stream.operations);

        assert_eq!(
            oldest_by_reason(&stream, interactive)[shared],
            OldestQueued::Since(now(10).tick),
            "the walk finds the next oldest"
        );
        assert!(!stream.queue.pending_oldest_unknown());

        // A younger one leaving does not matter.
        assert!(
            stream
                .operations
                .cancel(aged[0].0, &mut stream.queue)
                .is_some()
        );
        assert_eq!(
            oldest_by_reason(&stream, interactive)[shared],
            OldestQueued::Since(now(10).tick)
        );
    }

    #[test]
    fn the_age_of_a_requeued_action_counts_from_its_requeue() {
        let mut stream = occupied_stream(1);
        let op = admit_op_at(
            &mut stream.operations,
            &mut stream.queue,
            "operations/long-runner",
            &[0],
            100,
            1_000,
            1,
            0,
        );
        assert!(
            place_operation(
                op,
                &mut stream.operations,
                &mut stream.queue,
                &mut stream.workers
            )
            .is_some()
        );
        // It ran for two hours and is queued again; the worker still holds its reservation, so
        // it no longer fits.
        assert!(stream.operations.requeue(op, now(7_200), &mut stream.queue));
        fleet_scan(&mut stream, 8);

        let oldest = oldest_by_reason(&stream, qos::PriorityTier::Interactive);

        assert_eq!(
            oldest.values().copied().collect::<Vec<_>>(),
            [OldestQueued::Since(now(7_200).tick)],
            "the wait began at the requeue, not at the admission two hours earlier"
        );
    }

    #[test]
    fn a_tier_the_cursor_has_passed_is_reached_again_by_the_rotating_head_segment() {
        let mut stream = occupied_stream(1);
        // The previous scan ended in the Gate tier, so the next ones start with the others and
        // spend their budget on Interactive actions no worker could run.
        stream.queue.yield_scan(0, 200);
        for index in 0..4 {
            stream.enqueue_sized(&format!("interactive-{index}"), 100, 10_000);
        }
        let gate = stream.enqueue_sized("gate-fits", 200, 1_000);
        stream.enqueue_sized("gate-never-fits", 200, 10_000);
        // A continuation of an earlier scan stopped at the Gate action that fits.
        let mut cursor = NO_CURSOR;
        cursor[qos::PriorityTier::Gate.dispatch_index()] = stream
            .operations
            .get(gate)
            .map(|op| QueueKey::new(op.priority, op.seq, gate));
        stream.queue.set_scan_cursor(0, cursor);

        let scans = scans_until_placed(&mut stream, gate, false);

        assert!(
            scans.is_some_and(|scans| scans <= 3),
            "the front of the Gate tier is inspected within a rotation of the head segment: {scans:?}"
        );
    }

    /// Two workers with 1,500 m free, two Gate actions and four Interactive ones that fit
    /// neither, and an Interactive action that fits, with a scan limit of two: more blocked
    /// entries than one segment inspects in both tiers.
    fn two_blocked_tiers() -> (TierStream, OperationKey) {
        let mut stream = occupied_stream(2);
        for index in 0..2 {
            stream.enqueue_sized(&format!("gate-{index}"), 200, 3_000);
        }
        for index in 0..4 {
            stream.enqueue_sized(&format!("interactive-{index}"), 100, 3_000);
        }
        let placeable = stream.enqueue_sized("placeable", 100, 1_000);
        (stream, placeable)
    }

    /// Scans with a limit of two until `operation` is placed, optionally charging a dispatch
    /// after each scan, as a directly placed arrival does, which restarts the tier rotation.
    fn scans_until_placed(
        stream: &mut TierStream,
        operation: OperationKey,
        restart_rotation: bool,
    ) -> Option<usize> {
        for scans in 1..=12 {
            if fleet_scan(stream, 2)
                .iter()
                .any(|assignment| assignment.operation == operation)
            {
                return Some(scans);
            }
            if restart_rotation {
                stream.queue.record_dispatch(0, 100);
            }
        }
        None
    }

    /// What a scan decided for each queued entry: why it waits, and whether it holds a worker.
    fn verdicts(stream: &TierStream) -> Vec<(OperationKey, Option<&'static str>, bool)> {
        stream
            .queue
            .fleet_iter(0)
            .expect("fleet")
            .map(|entry| {
                let op = stream.operations.get(entry.key).expect("op");
                (
                    entry.key,
                    stream.queue.pending_reason(op),
                    stream.queue.held_by(0, entry).is_some(),
                )
            })
            .collect()
    }

    #[test]
    fn an_entry_gets_the_same_verdict_in_the_resume_segment_as_in_the_head_segment() {
        // The limit of one lets the head segment inspect a single entry and the resume segment
        // the next; the unlimited scan inspects every entry in the head segment.
        let blocked = || {
            let mut stream = occupied_stream(3);
            // Larger than any worker: blocked, but not feasible, so it takes no hold.
            stream.enqueue_sized("oversized", 100, 9_000);
            stream.enqueue_sized("feasible", 100, 3_000);
            stream
        };
        let (mut limited, mut unlimited) = (blocked(), blocked());
        fleet_scan(&mut limited, 1);
        fleet_scan(&mut unlimited, usize::MAX);
        let reference = verdicts(&unlimited);
        let inspected: Vec<_> = verdicts(&limited)
            .into_iter()
            .filter(|(_, reason, _)| reason.is_some())
            .collect();
        assert!(
            inspected.len() == 2 && inspected.iter().any(|(_, _, held)| *held),
            "the head segment inspected the oversized entry and the resume segment the feasible \
             one, which holds a worker: {inspected:?}"
        );
        for verdict in inspected {
            assert!(
                reference.contains(&verdict),
                "{verdict:?} differs from the verdict of the head segment: {reference:?}"
            );
        }
    }

    #[test]
    fn work_deep_in_one_tier_is_reached_while_another_tier_stays_blocked() {
        for restart_rotation in [false, true] {
            let (mut stream, placeable) = two_blocked_tiers();

            let scans = scans_until_placed(&mut stream, placeable, restart_rotation);

            // Seven entries of which two are inspected by each segment: within 2 * ceil(7 / 2).
            assert!(
                scans.is_some_and(|scans| scans <= 8),
                "placeable work behind two blocked tiers was reached after {scans:?} scans \
                 (rotation restarted after every scan: {restart_rotation})"
            );
        }
    }

    #[test]
    fn fleet_scan_of_the_fallback_fleet_places_behind_blocked_preferred_work() {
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
                &[1],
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
        scan_queue_for_fleet(1, 2, &mut operations, &mut queue, &mut workers, &mut out);
        assert_eq!(
            out.len(),
            1,
            "the fallback fleet's resume segment places it"
        );
        assert_eq!(out[0].operation, background);
        assert_eq!(out[0].segment, ScanSegment::Resume);
        assert_eq!(
            out[0].worker, preferred,
            "a scan of the fallback fleet still prefers the idle preferred worker"
        );
    }

    /// A scan counts each entry it evaluates in the segment that evaluated it, as placed or
    /// blocked.
    #[test]
    fn a_fleet_scan_counts_the_entries_each_segment_evaluates() {
        let (mut stream, _, small) = blocked_prefix(2);
        let placed = fleet_scan(&mut stream, 2);
        assert_eq!(
            placed
                .iter()
                .map(|assignment| assignment.operation)
                .collect::<Vec<_>>(),
            [small]
        );
        assert_eq!(
            stream.queue.take_scan_counts(),
            [
                crate::ScanCounts {
                    placed: 0,
                    blocked: 2
                },
                crate::ScanCounts {
                    placed: 1,
                    blocked: 0
                },
            ],
            "the head segment spends its budget on the two blocked entries, the resume segment places the small one"
        );
        assert_eq!(
            stream.queue.take_scan_counts(),
            [crate::ScanCounts::default(); 2],
            "a collection drains the counts"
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
        quiet.accept_load(
            crate::workers::WorkerLoadSnapshot {
                non_guaranteed_observed_cpu_millicores: 2_000,
                observed_cpu_millicores: 2_000,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 4_800,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            Some(&[(initial.assign_seq, 2_000, false)]),
        );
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
            unattributed_cpu_millicores: 0,
            higher_tier_cpu: None,
        };
        workers
            .get_mut(worker)
            .expect("worker")
            .accept_load(sample, Some(&[(placed.assign_seq, 2_000, false)]));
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
        let mut idle = Vec::new();
        for (index, cpu, remaining) in [(0, 7_000, 6_800), (1, 6_000, 3_000), (2, 3_000, 0)] {
            let name = format!("operations/gate-{index}");
            let key = admit_op(&mut ops, &mut queue, &name, &[0], 200, cpu, 1);
            let placed = place_operation(key, &mut ops, &mut queue, &mut workers).expect("placed");
            assert!(!placed.guaranteed);
            idle.push((placed.assign_seq, 0, false));
            let entry = workers.get_mut(worker).expect("worker");
            entry.accept_load(
                crate::workers::WorkerLoadSnapshot {
                    observed_cpu_millicores: 0,
                    non_guaranteed_observed_cpu_millicores: 0,
                    cpu_psi_percent: 0,
                    cpu_saturated: false,
                    reclaimable_cpu_millicores: 6_800,
                    sample_seq: index + 1,
                    unattributed_cpu_millicores: 0,
                    higher_tier_cpu: None,
                },
                Some(&idle),
            );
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
                placed.reservation.cpu_millicores,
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

    fn quiet_sample(sample_seq: u64, unattributed: u64) -> crate::workers::WorkerLoadSnapshot {
        crate::workers::WorkerLoadSnapshot {
            non_guaranteed_observed_cpu_millicores: 0,
            observed_cpu_millicores: 0,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 6_800,
            sample_seq,
            unattributed_cpu_millicores: unattributed,
            higher_tier_cpu: None,
        }
    }

    fn assign(
        workers: &mut WorkerRegistry,
        key: WorkerKey,
        cpu_millicores: u64,
        expected: u64,
        tier: qos::PriorityTier,
        guaranteed: bool,
    ) -> u64 {
        let reservation = ActionResources {
            cpu_millicores,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        workers
            .commit_assignment(key, reservation, tier, guaranteed, expected)
            .expect("assignment");
        workers.get(key).expect("worker").last_assigned_seq
    }

    #[test]
    fn an_attempt_counts_what_it_is_expected_to_use_until_it_is_measured() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let key = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let background = qos::PriorityTier::Background;
        let seq = assign(&mut workers, key, 4_000, 2_000, background, false);
        let worker = workers.get_mut(key).expect("worker");
        assert!(worker.accept_load(quiet_sample(1, 500), Some(&[])));
        assert_eq!(
            worker.used_cpu_millicores(qos::PriorityTier::Background),
            Some(2_500),
            "expected use plus the unattributed"
        );

        worker.accept_load(quiet_sample(2, 500), Some(&[(seq, 1_200, false)]));
        assert_eq!(
            worker.used_cpu_millicores(qos::PriorityTier::Background),
            Some(1_700),
            "the measured mean replaces it"
        );

        worker.accept_load(quiet_sample(3, 500), Some(&[(seq, 1_200, true)]));
        assert_eq!(
            worker.used_cpu_millicores(qos::PriorityTier::Background),
            Some(2_500),
            "a starved attempt's mean is too low and counts at least what is expected"
        );

        worker.accept_load(quiet_sample(4, 500), Some(&[]));
        assert_eq!(
            worker.used_cpu_millicores(qos::PriorityTier::Background),
            Some(2_500),
            "an attempt the report omits counts its expected use"
        );
    }

    #[test]
    fn an_attempt_that_ends_leaves_the_sum_at_once() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let key = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let background = qos::PriorityTier::Background;
        let first = assign(&mut workers, key, 2_000, 1_500, background, false);
        let second = assign(&mut workers, key, 2_000, 1_000, background, false);
        let worker = workers.get_mut(key).expect("worker");
        worker.accept_load(
            quiet_sample(1, 0),
            Some(&[(first, 1_800, false), (second, 900, false)]),
        );
        assert_eq!(
            worker.used_cpu_millicores(qos::PriorityTier::Background),
            Some(2_700)
        );
        let reservation = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        workers
            .on_attempt_executed(key, reservation, background, false, first)
            .expect("executed");
        assert_eq!(
            workers
                .get(key)
                .expect("worker")
                .used_cpu_millicores(qos::PriorityTier::Background),
            Some(900),
            "no later sample is needed for the ended attempt to stop counting"
        );
    }

    #[test]
    fn a_delayed_or_repeated_load_report_changes_nothing() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let key = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let background = qos::PriorityTier::Background;
        let seq = assign(&mut workers, key, 2_000, 1_500, background, false);
        let worker = workers.get_mut(key).expect("worker");
        worker.accept_load(quiet_sample(5, 0), Some(&[(seq, 800, false)]));
        assert!(!worker.accept_load(quiet_sample(5, 9_000), Some(&[(seq, 9_000, false)])));
        assert!(!worker.accept_load(quiet_sample(4, 9_000), Some(&[])));
        assert_eq!(
            worker.used_cpu_millicores(qos::PriorityTier::Background),
            Some(800)
        );
    }

    #[test]
    fn guaranteed_attempts_count_their_reservation_or_more_and_lower_tiers_only_until_measured() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let key = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let guaranteed = assign(
            &mut workers,
            key,
            3_000,
            3_000,
            qos::PriorityTier::Background,
            true,
        );
        let measured_low = assign(
            &mut workers,
            key,
            1_000,
            800,
            qos::PriorityTier::Background,
            false,
        );
        let unmeasured_low = assign(
            &mut workers,
            key,
            1_000,
            700,
            qos::PriorityTier::Background,
            false,
        );
        let gate = assign(
            &mut workers,
            key,
            1_000,
            600,
            qos::PriorityTier::Gate,
            false,
        );
        let worker = workers.get_mut(key).expect("worker");
        let report = [
            (guaranteed, 1_000, false),
            (measured_low, 900, false),
            (gate, 650, false),
        ];
        worker.accept_load(quiet_sample(1, 0), Some(&report));
        let _ = unmeasured_low;
        // Gate sees the guaranteed reservation, its own mean and the one lower-tier attempt
        // nobody measured; the measured lower-tier attempt is the Gate's to take.
        assert_eq!(
            worker
                .used_cpu_millicores(qos::PriorityTier::Gate)
                .expect("load"),
            3_000 + 650 + 700
        );
        // Background sees everything.
        assert_eq!(
            worker
                .used_cpu_millicores(qos::PriorityTier::Background)
                .expect("load"),
            3_000 + 900 + 700 + 650
        );
        // A guaranteed attempt that uses more than it reserved counts the excess.
        worker.accept_load(quiet_sample(2, 0), Some(&[(guaranteed, 4_200, false)]));
        assert_eq!(
            worker
                .used_cpu_millicores(qos::PriorityTier::Gate)
                .expect("load"),
            4_200 + 600 + 800 + 700
        );
    }

    #[test]
    fn a_worker_that_does_not_list_its_attempts_counts_its_pool_or_their_expected_use() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let key = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let _ = assign(
            &mut workers,
            key,
            2_000,
            1_500,
            qos::PriorityTier::Background,
            false,
        );
        let worker = workers.get_mut(key).expect("worker");
        worker.accept_load(
            crate::workers::WorkerLoadSnapshot {
                observed_cpu_millicores: 3_000,
                ..quiet_sample(1, 0)
            },
            None,
        );
        assert_eq!(
            worker.used_cpu_millicores(qos::PriorityTier::Background),
            Some(3_000)
        );
        worker.accept_load(
            crate::workers::WorkerLoadSnapshot {
                observed_cpu_millicores: 400,
                ..quiet_sample(2, 0)
            },
            None,
        );
        assert_eq!(
            worker.used_cpu_millicores(qos::PriorityTier::Background),
            Some(1_500)
        );
    }

    #[test]
    fn an_action_fits_by_what_it_is_expected_to_use_unless_the_client_floored_it() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let key = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let background = qos::PriorityTier::Background;
        let seq = assign(&mut workers, key, 6_000, 3_000, background, false);
        workers
            .get_mut(key)
            .expect("worker")
            .accept_load(quiet_sample(1, 0), Some(&[(seq, 3_000, false)]));
        let reserve = |workers: &mut WorkerRegistry, cpu_millicores, guaranteed, expected| {
            let reservation = ActionResources {
                cpu_millicores,
                memory: Bytes::gib(1),
                disk: Bytes::gib(1),
            };
            workers.commit_assignment(key, reservation, background, guaranteed, expected)
        };
        // 8,000 less 15% headroom and the 3,000 in use leaves 3,800, which the ledger (2,000 free)
        // would not give a reservation of 5,000, but an action that uses 2,500 of it fits.
        assert!(
            reserve(&mut workers, 5_000, true, 2_500).is_err(),
            "a floor fits whole"
        );
        assert!(
            reserve(&mut workers, 5_000, false, 2_500).is_ok(),
            "an estimate fits by use"
        );
        // Now 5,500 is in use: 1,300 left, so what uses 1,400 no longer fits and what uses 1,300 does.
        assert!(reserve(&mut workers, 5_000, false, 1_400).is_err());
        assert!(reserve(&mut workers, 5_000, false, 1_300).is_ok());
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
            entry.accept_load(
                crate::workers::WorkerLoadSnapshot {
                    observed_cpu_millicores: 2_000,
                    non_guaranteed_observed_cpu_millicores: 2_000,
                    cpu_psi_percent: 0,
                    cpu_saturated: false,
                    reclaimable_cpu_millicores: 4_800,
                    sample_seq: 1,
                    unattributed_cpu_millicores: 0,
                    higher_tier_cpu: None,
                },
                Some(&[(placed.assign_seq, 2_000, false)]),
            );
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
        entry.accept_load(
            crate::workers::WorkerLoadSnapshot {
                non_guaranteed_observed_cpu_millicores: 0,
                observed_cpu_millicores: 0,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 6_800,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            None,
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
            .commit_assignment(
                worker,
                whole,
                PriorityTier::Background,
                false,
                whole.cpu_millicores,
            )
            .expect("background assigned");
        let background = workers.get(worker).expect("worker").last_assigned_seq;
        let record = workers.get_mut(worker).expect("worker");
        let load = WorkerLoadSnapshot {
            observed_cpu_millicores: 8_000,
            non_guaranteed_observed_cpu_millicores: 8_000,
            cpu_psi_percent: 30,
            cpu_saturated: true,
            reclaimable_cpu_millicores: 0,
            sample_seq: 1,
            unattributed_cpu_millicores: 0,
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
        // The Gate may take what the measured background attempt uses.
        let measured = [(background, 8_000, false)];
        assert!(record.accept_load(load, Some(&measured)));
        workers
            .commit_assignment(
                worker,
                whole,
                PriorityTier::Gate,
                true,
                whole.cpu_millicores,
            )
            .expect("gate assigned");
        let record = workers.get_mut(worker).expect("worker");
        assert!(record.accept_load(
            WorkerLoadSnapshot {
                sample_seq: 2,
                unattributed_cpu_millicores: 0,
                ..load
            },
            Some(&measured)
        ));
        assert_eq!(record.effective_cpu_free(PriorityTier::Gate), 0);
        assert!(
            workers
                .commit_assignment(
                    worker,
                    whole,
                    PriorityTier::Gate,
                    true,
                    whole.cpu_millicores
                )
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
        entry.accept_load(
            crate::workers::WorkerLoadSnapshot {
                observed_cpu_millicores: 6_000,
                non_guaranteed_observed_cpu_millicores: 6_000,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 7_600,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            Some(&[(seq, 6_000, false)]),
        );
        // The floor counts its 8,000 and the normal attempt its measured 6,000; the headroom (2,400 of
        // the 16,000) keeps the two unreserved cores free, and reclamation cannot invade the floor.
        assert_eq!(entry.effective_cpu_free(qos::PriorityTier::Background), 0);
        entry.accept_load(
            crate::workers::WorkerLoadSnapshot {
                observed_cpu_millicores: 8_000,
                non_guaranteed_observed_cpu_millicores: 8_000,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 5_600,
                sample_seq: 2,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            Some(&[(seq, 8_000, false)]),
        );
        assert_eq!(entry.effective_cpu_free(qos::PriorityTier::Background), 0);
        entry.accept_load(
            crate::workers::WorkerLoadSnapshot {
                observed_cpu_millicores: 8_000,
                non_guaranteed_observed_cpu_millicores: 0,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 5_600,
                sample_seq: 3,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            Some(&[(seq, 0, false)]),
        );
        assert_eq!(
            entry.effective_cpu_free(qos::PriorityTier::Background),
            5_600,
            "16,000 less the headroom and the floor's 8,000"
        );
    }

    #[test]
    fn idle_worker_preserves_full_physical_cpu_after_load_sample() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let worker = register_worker(&mut workers, "preferred", "worker", 1, 8_000, 32);
        let entry = workers.get_mut(worker).expect("worker");
        entry.accept_load(
            crate::workers::WorkerLoadSnapshot {
                observed_cpu_millicores: 200,
                non_guaranteed_observed_cpu_millicores: 0,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 6_600,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            None,
        );
        assert_eq!(
            entry.effective_cpu_free(qos::PriorityTier::Background),
            8_000
        );
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let big = admit_op(&mut ops, &mut queue, "operations/big", &[0], 100, 8_000, 1);
        assert!(place_operation(big, &mut ops, &mut queue, &mut workers).is_some());
    }

    #[test]
    fn measured_cpu_shortage_is_distinct_from_a_reservation_misfit() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).unwrap();
        let worker = register_worker(&mut workers, "preferred", "busy", 1, 8_000, 32);
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).unwrap();
        let busy = admit_op(&mut ops, &mut queue, "operations/busy", &[0], 100, 1_000, 1);
        let _placed = place_operation(busy, &mut ops, &mut queue, &mut workers).unwrap();
        let record = workers.get_mut(worker).unwrap();
        record.accept_load(
            crate::workers::WorkerLoadSnapshot {
                observed_cpu_millicores: 6_000,
                non_guaranteed_observed_cpu_millicores: 6_000,
                cpu_psi_percent: 0,
                cpu_saturated: false,
                reclaimable_cpu_millicores: 800,
                sample_seq: 1,
                unattributed_cpu_millicores: 0,
                higher_tier_cpu: None,
            },
            None,
        );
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
            unattributed_cpu_millicores: 0,
            higher_tier_cpu: None,
        };
        workers.get_mut(hot).expect("hot").accept_load(load, None);
        workers.get_mut(cool).expect("cool").accept_load(
            crate::workers::WorkerLoadSnapshot {
                non_guaranteed_observed_cpu_millicores: 0,
                observed_cpu_millicores: 1_000,
                ..load
            },
            None,
        );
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
                4_000,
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
            .commit_assignment(
                w_b,
                r4k,
                qos::PriorityTier::Background,
                false,
                r4k.cpu_millicores,
            )
            .expect("b");
        workers
            .commit_assignment(w_c, r1k, qos::PriorityTier::Gate, false, r1k.cpu_millicores)
            .expect("c");
        workers
            .commit_assignment(
                w_d,
                r2k,
                qos::PriorityTier::Background,
                false,
                r2k.cpu_millicores,
            )
            .expect("d");
        // Keep w_a at 25% with seq=4? No, give w_a 0 gate_running and assign it BEFORE w_d?
        // Actually w_d got seq=3 above; let's assign w_a BEFORE w_d by committing w_a then w_d?
        // Here w_d already got seq=3, so if w_a gets seq=4, w_d has lower last_assigned_seq (LRU)!
        workers
            .commit_assignment(
                w_a,
                r2k,
                qos::PriorityTier::Background,
                false,
                r2k.cpu_millicores,
            )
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
                .commit_assignment(
                    worker,
                    busy,
                    qos::PriorityTier::Background,
                    false,
                    busy.cpu_millicores,
                )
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
                1_000,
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
                .commit_assignment(
                    worker,
                    busy,
                    qos::PriorityTier::Background,
                    false,
                    busy.cpu_millicores,
                )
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

    fn pinned_op(
        ops: &mut Operations,
        queue: &mut OperationQueue,
        name: &str,
        environment: &str,
    ) -> OperationKey {
        let mut new = new_operation(name, &[0], 100, 1_000, 1);
        new.environment = environment.parse().expect("identity");
        admit_new(ops, queue, new)
    }

    fn worker_on(workers: &mut WorkerRegistry, seed: u8, environment: &str) -> WorkerKey {
        register_worker_on(
            workers,
            "preferred",
            &format!("i-{seed}"),
            seed,
            environment,
        )
    }

    #[test]
    fn pinned_actions_run_only_on_workers_with_that_rootfs() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        let old = worker_on(&mut workers, 1, "host:old");
        let new = worker_on(&mut workers, 2, "host:new");

        let pinned = pinned_op(&mut ops, &mut queue, "operations/pinned", "host:new");
        let record = ops.get(pinned).expect("operation");
        assert!(!is_eligible(workers.get(old).expect("old"), record));
        assert!(is_eligible(workers.get(new).expect("new"), record));
        let placed = place_operation(pinned, &mut ops, &mut queue, &mut workers).expect("placed");
        assert_eq!(
            placed.worker, new,
            "the older rootfs never takes pinned work"
        );
    }

    #[test]
    fn pinned_action_waits_when_only_older_rootfs_workers_have_capacity() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");
        worker_on(&mut workers, 1, "host:old");

        let pinned = pinned_op(&mut ops, &mut queue, "operations/pinned", "host:new");
        assert!(place_operation(pinned, &mut ops, &mut queue, &mut workers).is_none());
        assert_eq!(
            ops.get(pinned).expect("operation").stage,
            OperationStage::Queued
        );

        let current = worker_on(&mut workers, 2, "host:new");
        let placed = place_operation(pinned, &mut ops, &mut queue, &mut workers).expect("placed");
        assert_eq!(placed.worker, current, "only the current rootfs takes it");
    }

    #[test]
    fn ineligible_workers_never_receive_assignments() {
        let cat = two_fleet_catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(cat.len()).expect("queue");

        let mut reg = WorkerRegistration {
            effective_max_inflight: None,
            instance: Arc::new(InstanceId::try_new("i-1").expect("instance")),
            instance_type: None,
            fleet: FleetName::try_new("preferred").expect("fleet"),
            gang_version: "0.3.8".to_owned(),
            properties: BTreeMap::new(),
            capacity: ActionResources {
                cpu_millicores: 8_000,
                memory: Bytes::gib(16),
                disk: Bytes::gib(100),
            },
            ceilings: ActionResources::default(),
            max_inflight: Some(NonZeroU32::MIN),
            single_use: false,
            environment: Some("host:test".parse().expect("identity")),
            uuid_bytes: [2; 16],
        };
        let good = workers
            .register(now(1), "0.3.9", false, reg.clone())
            .expect("good");
        assert!(!workers.get(good).expect("old build").is_current_build());

        let op1 = admit_op(&mut ops, &mut queue, "operations/1", &[0], 100, 1_000, 1);
        let op2 = admit_op(&mut ops, &mut queue, "operations/2", &[0], 100, 1_000, 1);

        // `good` takes `op1` and hits `max_inflight = 1`.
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
