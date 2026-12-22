//! Priority-ordered queue indices for pending scheduler operations.
//!
//! Queue ordering is higher-priority-first (`Reverse<i32>`), breaking ties by oldest admission
//! sequence (`u64`), and finally by [`OperationKey`] for strict uniqueness.

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::mem;
use std::time::Duration;

use gang_clock::Tick;
use gang_config::HeadroomTuning;
use gang_types::{FleetCountError, FleetSet, MAX_FLEETS};

use crate::operations::{Operation, OperationKey, Operations};
use crate::pending::{Block, Coverage, OldestQueued, Pending};
use crate::qos::PriorityTier;
use crate::workers::WorkerKey;

// Unit-cost deficit round robin: each tier retains at most one bounded quantum.
#[derive(Debug, Clone)]
struct FleetQueue {
    tiers: [BTreeSet<QueueKey>; PriorityTier::DISPATCH_ORDER.len()],
    next_tier: usize,
    remaining: [u32; PriorityTier::DISPATCH_ORDER.len()],
    // Ephemeral inspection offset into `ordered_tiers()`, advanced only on scan-budget
    // exhaustion so blocked credited tiers cannot starve runnable exhausted tiers.
    scan_offset: usize,
    /// One hold per held head, sorted by head, each on a distinct worker.
    holds: Vec<HeadroomHold>,
    /// The same holds by pinned worker, sorted by worker, so occupancy checks need no scan.
    pinned: Vec<(WorkerKey, QueueKey)>,
    /// Per tier, when the earliest action whose placement failed for capacity this pass, and
    /// that holds no worker, reaches `[actions.headroom] wait`.
    age_check_at: [Option<Tick>; PriorityTier::DISPATCH_ORDER.len()],
    /// Whether a hold left or a holder's reservation changed since the holds were last
    /// re-planned.
    replan: bool,
    /// Holds this scan's re-plan displaced with nowhere to go, sorted by head. They return if
    /// the head that took their worker starts before the tier scan, and are released otherwise.
    parked: Vec<HeadroomHold>,
    // Last entry the resume segment of a fleet scan inspected per tier. The next resume segment
    // continues after it, so entries behind a long run of blocked heads are still inspected. It
    // is cleared when a resume segment reaches the end of the queue. Arrivals ahead of it do not
    // move it: the head segment inspects the front, and the wrap brings the rest around.
    resume: ScanCursor,
}

/// Where a placement scan of one fleet stopped, per priority tier.
pub(crate) type ScanCursor = [Option<QueueKey>; PriorityTier::DISPATCH_ORDER.len()];

pub(crate) const NO_CURSOR: ScanCursor = [None; PriorityTier::DISPATCH_ORDER.len()];

impl Default for FleetQueue {
    fn default() -> Self {
        Self {
            tiers: std::array::from_fn(|_| BTreeSet::new()),
            next_tier: 0,
            remaining: PriorityTier::DISPATCH_ORDER.map(PriorityTier::dispatch_weight),
            scan_offset: 0,
            holds: Vec::new(),
            pinned: Vec::new(),
            age_check_at: [None; PriorityTier::DISPATCH_ORDER.len()],
            replan: false,
            parked: Vec::new(),
            resume: NO_CURSOR,
        }
    }
}

impl FleetQueue {
    fn advance(&mut self) {
        self.next_tier = (self.next_tier + 1) % self.tiers.len();
    }

    fn insert(&mut self, entry: QueueKey) {
        self.tiers[PriorityTier::from_priority(entry.priority.0).dispatch_index()].insert(entry);
    }

    fn remove(&mut self, entry: &QueueKey) {
        let tier = PriorityTier::from_priority(entry.priority.0).dispatch_index();
        self.tiers[tier].remove(entry);
        if self.tiers[tier].is_empty() {
            self.age_check_at[tier] = None;
        }
        if self.tiers.iter().all(BTreeSet::is_empty) {
            self.next_tier = 0;
            self.remaining = PriorityTier::DISPATCH_ORDER.map(PriorityTier::dispatch_weight);
            self.scan_offset = 0;
            self.resume = NO_CURSOR;
        } else if tier == self.next_tier && self.tiers[tier].is_empty() {
            self.advance();
        }
    }

    fn ordered_tiers(&self) -> [usize; PriorityTier::DISPATCH_ORDER.len()] {
        let mut order = [0; PriorityTier::DISPATCH_ORDER.len()];
        let mut len = 0;
        for credited in [true, false] {
            for offset in 0..self.tiers.len() {
                let tier = (self.next_tier + offset) % self.tiers.len();
                if (self.remaining[tier] > 0) == credited {
                    order[len] = tier;
                    len += 1;
                }
            }
        }
        order
    }

    fn scan_tiers(&self) -> [usize; PriorityTier::DISPATCH_ORDER.len()] {
        let mut order = self.ordered_tiers();
        let shift = self.scan_offset % order.len();
        order.rotate_left(shift);
        order
    }

    fn record_dispatch(&mut self, priority: i32) {
        self.scan_offset = 0;
        let tier = PriorityTier::from_priority(priority).dispatch_index();
        self.remaining[tier] = self.remaining[tier].saturating_sub(1);
        if !self.tiers[self.next_tier].is_empty()
            && self.remaining[self.next_tier] > 0
            && tier != self.next_tier
        {
            // Preserve the blocked cursor tier's entitlement while rotating backfill tiers
            // fairly once every non-cursor tier has spent its current quantum.
            if (0..self.tiers.len())
                .all(|index| index == self.next_tier || self.remaining[index] == 0)
            {
                for index in 0..self.tiers.len() {
                    if index != self.next_tier {
                        self.remaining[index] =
                            PriorityTier::DISPATCH_ORDER[index].dispatch_weight();
                    }
                }
            }
            return;
        }
        if !self.tiers[tier].is_empty() && self.remaining[tier] > 0 {
            self.next_tier = tier;
            return;
        }
        if self
            .tiers
            .iter()
            .enumerate()
            .all(|(index, entries)| entries.is_empty() || self.remaining[index] == 0)
        {
            self.remaining = PriorityTier::DISPATCH_ORDER.map(PriorityTier::dispatch_weight);
        }
        for offset in 1..=self.tiers.len() {
            let next = (tier + offset) % self.tiers.len();
            if !self.tiers[next].is_empty() && self.remaining[next] > 0 {
                self.next_tier = next;
                return;
            }
        }
    }

    fn next_entry(
        &self,
        previous: &[Option<QueueKey>; PriorityTier::DISPATCH_ORDER.len()],
    ) -> Option<QueueKey> {
        use std::ops::Bound::{Excluded, Unbounded};

        let entries: [Option<QueueKey>; PriorityTier::DISPATCH_ORDER.len()] =
            std::array::from_fn(|tier| match previous[tier] {
                Some(key) => self.tiers[tier]
                    .range((Excluded(key), Unbounded))
                    .next()
                    .copied(),
                None => self.tiers[tier].first().copied(),
            });
        for tier in self.scan_tiers() {
            if let Some(entry) = entries[tier] {
                return Some(entry);
            }
        }
        None
    }

    fn iter(&self) -> impl Iterator<Item = QueueKey> + '_ {
        self.tiers.iter().flatten().copied()
    }

    fn pin(&mut self, worker: WorkerKey, head: QueueKey) {
        let position = self.pinned.partition_point(|&(pinned, _)| pinned < worker);
        self.pinned.insert(position, (worker, head));
    }

    fn unpin(&mut self, worker: WorkerKey) {
        if let Ok(position) = self
            .pinned
            .binary_search_by_key(&worker, |&(pinned, _)| pinned)
        {
            self.pinned.remove(position);
        }
    }

    fn yield_scan(&mut self, priority: i32) {
        // Inspection must progress even when no assignment can consume dispatch credit
        // and even when runnable fallback tiers have already spent their current quantum.
        let tier = PriorityTier::from_priority(priority).dispatch_index();
        let order = self.ordered_tiers();
        let position = order.iter().position(|&entry| entry == tier).unwrap_or(0);
        self.scan_offset = (position + 1) % order.len();
    }
}

/// Total order key for queued operations: highest priority first, then oldest `seq`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QueueKey {
    /// Inverted priority so higher numeric priority sorts first.
    pub priority: Reverse<i32>,
    /// Monotonic admission sequence number, preserved across deduplication and requeues.
    pub seq: u64,
    /// Generation-checked slab key of the queued operation.
    pub key: OperationKey,
}

impl QueueKey {
    pub(crate) const fn tier(self) -> PriorityTier {
        PriorityTier::from_priority(self.priority.0)
    }

    /// Constructs a [`QueueKey`] from priority, admission sequence, and operation key.
    #[must_use]
    pub const fn new(priority: i32, seq: u64, key: OperationKey) -> Self {
        Self {
            priority: Reverse(priority),
            seq,
            key,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct HeadroomHold {
    head: QueueKey,
    worker: WorkerKey,
    started_at: Tick,
    shadow: Option<BackfillShadow>,
    /// When the head is projected to fit the pinned worker; an overdue horizon later, the hold is
    /// re-planned even if nothing else happens.
    drain: Option<Tick>,
}

#[derive(Debug, Clone, Copy)]
enum BackfillShadow {
    Active(Tick),
    Inherited(Tick),
    Drained(Tick),
}

/// Controller-term headroom transitions, attributed by priority tier.
#[derive(Debug, Clone, Copy, Default)]
pub struct HeadroomEvents {
    /// Holds installed on a worker.
    pub started: u64,
    /// Holds released by dispatch of their head.
    pub dispatched: u64,
    /// Holds whose action left the queue or was reindexed.
    pub removed: u64,
    /// Holds invalidated by worker or action eligibility changes.
    pub ineligible: u64,
    /// Holds relinquished to leave an unheld worker after capacity shrank.
    pub capacity: u64,
    /// Holds displaced by a higher-tier head, at the fleet's cap or from the worker it pins.
    pub displaced: u64,
    /// Holds moved to a free worker, or one a lower tier held, projected to fit their head
    /// strictly sooner.
    pub repinned: u64,
    /// Holds that took the worker of a younger same-tier hold, projected to fit their head
    /// strictly sooner, leaving theirs to it.
    pub compressed: u64,
}

impl HeadroomEvents {
    /// All transition counters and their metric labels.
    #[must_use]
    pub const fn counts(self) -> [(&'static str, u64); 8] {
        [
            ("started", self.started),
            ("dispatched", self.dispatched),
            ("removed", self.removed),
            ("ineligible", self.ineligible),
            ("capacity", self.capacity),
            ("displaced", self.displaced),
            ("repinned", self.repinned),
            ("compressed", self.compressed),
        ]
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum HeadroomRelease {
    Dispatched,
    Removed,
    Ineligible,
    Capacity,
    Displaced,
}

/// Global and per-fleet priority queue indices for queued operations.
///
/// An operation sits in `global` and in its tier's index in every candidate fleet, giving
/// `O((|candidates| + 1) * log n)` enqueue/dequeue and `O(limit)` ordered iteration for both
/// snapshots and placement scans. Tier selection and dispatch accounting are constant-time;
/// each fleet owns an independent weighted round-robin cursor, with no accumulated idle credit.
#[derive(Debug, Clone)]
pub struct OperationQueue {
    global: BTreeSet<QueueKey>,
    pending: Pending,
    /// Operations whose reason was voided while they stayed alive, until an evaluation of every
    /// candidate fleet gives them a new one.
    unreasoned: BTreeSet<OperationKey>,
    by_fleet: Vec<FleetQueue>,
    headroom_tuning: HeadroomTuning,
    backfill_cleanup_grace: Duration,
    released_backfills: Vec<WorkerKey>,
    headroom_now: Tick,
    headroom_events: [HeadroomEvents; PriorityTier::DISPATCH_ORDER.len()],
    scan_counts: [ScanCounts; 2],
}

/// How many queued entries one segment of the placement scans evaluated since the last
/// collection, and how each evaluation ended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScanCounts {
    /// Entries that were assigned a worker.
    pub placed: u64,
    /// Entries that stayed queued: blocked, or refused when the assignment was committed.
    pub blocked: u64,
}

impl Default for OperationQueue {
    fn default() -> Self {
        Self {
            global: BTreeSet::new(),
            pending: Pending::new(MAX_FLEETS),
            unreasoned: BTreeSet::new(),
            by_fleet: vec![FleetQueue::default(); MAX_FLEETS],
            headroom_tuning: HeadroomTuning::default(),
            backfill_cleanup_grace: Duration::ZERO,
            released_backfills: Vec::new(),
            headroom_now: Tick::ORIGIN,
            headroom_events: [HeadroomEvents::default(); PriorityTier::DISPATCH_ORDER.len()],
            scan_counts: [ScanCounts::default(); 2],
        }
    }
}

impl OperationQueue {
    /// Creates an empty queue supporting `fleet_count` fleets.
    ///
    /// # Errors
    ///
    /// Returns [`FleetCountError`] if `fleet_count > MAX_FLEETS`.
    pub fn new(fleet_count: usize) -> Result<Self, FleetCountError> {
        if fleet_count > MAX_FLEETS {
            return Err(FleetCountError { count: fleet_count });
        }
        Ok(Self {
            global: BTreeSet::new(),
            pending: Pending::new(fleet_count),
            unreasoned: BTreeSet::new(),
            by_fleet: vec![FleetQueue::default(); fleet_count],
            headroom_tuning: HeadroomTuning::default(),
            backfill_cleanup_grace: Duration::ZERO,
            released_backfills: Vec::new(),
            headroom_now: Tick::ORIGIN,
            headroom_events: [HeadroomEvents::default(); PriorityTier::DISPATCH_ORDER.len()],
            scan_counts: [ScanCounts::default(); 2],
        })
    }

    /// Returns the number of configured fleets indexed by this queue.
    #[must_use]
    pub fn fleet_count(&self) -> usize {
        self.by_fleet.len()
    }

    /// Returns the total number of distinct queued operations.
    #[must_use]
    pub fn len(&self) -> usize {
        self.global.len()
    }

    /// Returns `true` when no operations are queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.global.is_empty()
    }

    /// Returns the number of queued operations eligible for `fleet`.
    #[must_use]
    pub fn fleet_len(&self, fleet: usize) -> usize {
        self.by_fleet
            .get(fleet)
            .map_or(0, |index| index.tiers.iter().map(BTreeSet::len).sum())
    }

    /// Returns the number of queued operations eligible for `fleet` in `tier`.
    #[must_use]
    pub fn tier_len(&self, fleet: usize, tier: PriorityTier) -> usize {
        self.by_fleet
            .get(fleet)
            .map_or(0, |index| index.tiers[tier.dispatch_index()].len())
    }

    /// Whether `entry` is in `fleet`'s index for its tier, or in the global order without a fleet.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn contains(&self, fleet: Option<usize>, entry: QueueKey) -> bool {
        match fleet {
            None => self.global.contains(&entry),
            Some(fleet) => self.by_fleet.get(fleet).is_some_and(|index| {
                index.tiers[PriorityTier::from_priority(entry.priority.0).dispatch_index()]
                    .contains(&entry)
            }),
        }
    }

    /// Current placement scan epoch for `fleet`, incremented at each fleet scan.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn scan_epoch(&self, fleet: usize) -> u64 {
        self.pending.scan_epoch(fleet)
    }

    /// The fleet whose current placement scan epoch stamped `op`'s pending reason, if any.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn pending_scan_fleet(&self, op: &Operation) -> Option<usize> {
        self.pending.current_scan_fleet(op)
    }

    /// Queued entries in `fleet` that a placement scan of budget `limit` could have inspected:
    /// up to `limit` from the front of each tier (head segment) and up to `limit` ending at each
    /// tier's resume cursor, or at the tail when the cursor wrapped (resume segment).
    #[cfg(any(test, feature = "test-support"))]
    pub fn scan_window(&self, fleet: usize, limit: usize) -> impl Iterator<Item = QueueKey> + '_ {
        self.by_fleet.get(fleet).into_iter().flat_map(move |index| {
            index
                .tiers
                .iter()
                .zip(index.resume)
                .flat_map(move |(tier, cursor)| {
                    let head = tier.iter().copied().take(limit);
                    let upper = match cursor {
                        Some(at) => std::ops::Bound::Included(at),
                        None => std::ops::Bound::Unbounded,
                    };
                    let resume = tier
                        .range((std::ops::Bound::Unbounded, upper))
                        .rev()
                        .copied()
                        .take(limit);
                    head.chain(resume)
                })
        })
    }

    /// Inserts an operation into the global index and every candidate fleet index.
    pub fn enqueue(&mut self, key: OperationKey, candidates: FleetSet, priority: i32, seq: u64) {
        let entry = QueueKey::new(priority, seq, key);
        self.global.insert(entry);
        for fleet in candidates {
            if let Some(index) = self.by_fleet.get_mut(fleet) {
                index.insert(entry);
            }
        }
    }

    /// Removes an operation from the global index and every candidate fleet index.
    ///
    /// Returns `true` if the operation was present in the global index.
    pub fn dequeue(
        &mut self,
        key: OperationKey,
        candidates: FleetSet,
        priority: i32,
        seq: u64,
    ) -> bool {
        let entry = QueueKey::new(priority, seq, key);
        let removed = self.global.remove(&entry);
        for fleet in candidates {
            self.clear_headroom(fleet, entry, HeadroomRelease::Removed);
            if let Some(index) = self.by_fleet.get_mut(fleet) {
                index.remove(&entry);
            }
        }
        removed
    }

    /// Re-indexes a queued operation after priority promotion, preserving its original `seq`.
    ///
    /// Returns `true` if the operation was present in the global index before promotion.
    pub fn promote(
        &mut self,
        key: OperationKey,
        candidates: FleetSet,
        old_priority: i32,
        new_priority: i32,
        seq: u64,
    ) -> bool {
        if old_priority == new_priority {
            return self.global.contains(&QueueKey::new(old_priority, seq, key));
        }
        if !self.dequeue(key, candidates, old_priority, seq) {
            return false;
        }
        self.enqueue(key, candidates, new_priority, seq);
        true
    }

    /// Updates the candidate fleet indices for an already-queued operation.
    pub fn update_candidates(
        &mut self,
        key: OperationKey,
        old_candidates: FleetSet,
        new_candidates: FleetSet,
        priority: i32,
        seq: u64,
    ) {
        let entry = QueueKey::new(priority, seq, key);
        if !self.global.contains(&entry) {
            return;
        }
        for fleet in old_candidates {
            if !new_candidates.contains(fleet) {
                self.clear_headroom(fleet, entry, HeadroomRelease::Ineligible);
                if let Some(index) = self.by_fleet.get_mut(fleet) {
                    index.remove(&entry);
                }
            }
        }
        for fleet in new_candidates {
            if !old_candidates.contains(fleet)
                && let Some(index) = self.by_fleet.get_mut(fleet)
            {
                index.insert(entry);
            }
        }
    }

    /// Iterates over all queued operations in priority/sequence order.
    pub fn global_iter(&self) -> impl Iterator<Item = QueueKey> + '_ {
        self.global.iter().copied()
    }

    pub(crate) fn global_tier_head(&self, tier: PriorityTier) -> Option<QueueKey> {
        let highest = match tier {
            PriorityTier::Gate => i32::MAX,
            PriorityTier::Interactive => crate::qos::GATE_PRIORITY_THRESHOLD - 1,
            PriorityTier::Background => crate::qos::INTERACTIVE_PRIORITY_THRESHOLD - 1,
        };
        self.global
            .range(QueueKey::new(highest, 0, OperationKey::from_raw(0, 0))..)
            .next()
            .copied()
            .filter(|entry| entry.tier() == tier)
    }

    pub(crate) fn record_block(
        &mut self,
        operations: &mut Operations,
        entry: QueueKey,
        fleet: Option<usize>,
        block: Block,
        coverage: Coverage,
    ) {
        if coverage == Coverage::Part {
            return;
        }
        if let Some(op) = operations.get_mut(entry.key) {
            let fleet = fleet.or_else(|| op.candidates.into_iter().next());
            if self.pending.set(op, Some(block), fleet) {
                self.pending.transitions.push((entry.key, block));
            }
        }
    }

    /// Takes the operations whose pending reason class changed since the last call.
    pub(crate) fn take_pending_transitions(
        &mut self,
    ) -> std::vec::Drain<'_, (OperationKey, Block)> {
        self.pending.transitions.drain(..)
    }

    /// Forgets why `op` could not be placed because it is leaving the queue.
    pub(crate) fn clear_block(&mut self, op: &mut Operation) {
        self.pending.set(op, None, None);
    }

    /// Voids why the live operation `key` could not be placed because what decided it changed (a
    /// promotion, a refit, a requeue). The operation is owed an evaluation of every candidate
    /// fleet, which [`take_unreasoned`](Self::take_unreasoned) hands to the scheduler: a scan
    /// stops at its limit and a worker scan records nothing, so neither can be relied on to
    /// give it a reason again.
    pub(crate) fn void_block(&mut self, key: OperationKey, op: &mut Operation) {
        self.pending.set(op, None, None);
        self.unreasoned.insert(key);
    }

    /// Takes the operations owed an evaluation since the last call.
    pub(crate) fn take_unreasoned(&mut self) -> BTreeSet<OperationKey> {
        std::mem::take(&mut self.unreasoned)
    }

    /// The operation holding the worker `op` last waited for, when its reason is `held_by`.
    #[must_use]
    pub fn pending_holder(&self, op: &Operation) -> Option<OperationKey> {
        match self.pending.get(op)? {
            Block::HeldBy { head, .. } => Some(head.key),
            _ => None,
        }
    }

    pub(crate) fn pending_block(&self, op: &Operation) -> Option<Block> {
        self.pending.get(op)
    }

    /// The label of the last placement reason of `op`, as it counts in
    /// [`pending_cells`](Self::pending_cells), or `None` while it has none.
    #[must_use]
    pub fn pending_reason(&self, op: &Operation) -> Option<&'static str> {
        self.pending
            .get(op)
            .map(|block| Block::LABELS[block.index()])
    }

    /// Every tier and last placement reason with how many operations are queued and when the
    /// oldest of them was.
    pub fn pending_cells(
        &self,
    ) -> impl Iterator<Item = (PriorityTier, &'static str, u64, OldestQueued)> + '_ {
        self.pending.cells()
    }

    /// Whether some cell of [`pending_cells`](Self::pending_cells) lacks its oldest tick.
    #[must_use]
    pub fn pending_oldest_unknown(&self) -> bool {
        self.pending.has_unknown()
    }

    /// Makes the unknown oldest ticks exact again. It walks the queue: callers do it rarely.
    pub fn repair_pending_oldest(&mut self, operations: &Operations) {
        self.pending.repair(
            self.global
                .iter()
                .filter_map(|entry| operations.get(entry.key)),
        );
    }

    /// Changes whenever a queued-action count by pending reason or tier changes, and with it the
    /// cells of [`pending_cells`](Self::pending_cells), repairs aside.
    #[must_use]
    pub fn pending_count_revision(&self) -> u64 {
        self.pending.revision
    }

    /// Starts a placement pass over `fleet`; the blocked actions it meets schedule the next
    /// hold checks afresh.
    pub(crate) fn begin_scan(&mut self, fleet: usize) {
        self.pending.begin_scan(fleet);
        if let Some(index) = self.by_fleet.get_mut(fleet) {
            index.age_check_at = [None; PriorityTier::DISPATCH_ORDER.len()];
        }
    }

    /// Highest-priority headroom hold in this fleet, if any.
    #[must_use]
    pub fn headroom(&self, fleet: usize) -> Option<(QueueKey, WorkerKey)> {
        self.headrooms(fleet).next()
    }

    /// Active headroom holds, highest-priority head first.
    pub fn headrooms(&self, fleet: usize) -> impl Iterator<Item = (QueueKey, WorkerKey)> + '_ {
        self.by_fleet
            .get(fleet)
            .into_iter()
            .flat_map(|index| &index.holds)
            .map(|hold| (hold.head, hold.worker))
    }

    /// The first hold whose head sorts after `after`, so callers can release holds as they walk.
    pub(crate) fn next_headroom(
        &self,
        fleet: usize,
        after: Option<QueueKey>,
    ) -> Option<(QueueKey, WorkerKey)> {
        let holds = &self.by_fleet.get(fleet)?.holds;
        let start = after.map_or(0, |after| holds.partition_point(|hold| hold.head <= after));
        holds.get(start).map(|hold| (hold.head, hold.worker))
    }

    /// Worker pinned by `head`'s hold in `fleet`, if it holds one.
    pub(crate) fn held_by(&self, fleet: usize, head: QueueKey) -> Option<WorkerKey> {
        self.hold(fleet, head).map(|hold| hold.worker)
    }

    /// Head whose hold pins `worker` in `fleet`, if any.
    #[must_use]
    pub fn holder_of(&self, fleet: usize, worker: WorkerKey) -> Option<QueueKey> {
        let pinned = &self.by_fleet.get(fleet)?.pinned;
        let position = pinned
            .binary_search_by_key(&worker, |&(pinned, _)| pinned)
            .ok()?;
        pinned.get(position).map(|&(_, head)| head)
    }

    /// The youngest hold in `fleet` whose head `matches`, searching the lowest tier first.
    pub(crate) fn last_hold_where(
        &self,
        fleet: usize,
        matches: impl Fn(QueueKey) -> bool,
    ) -> Option<QueueKey> {
        self.by_fleet
            .get(fleet)?
            .holds
            .iter()
            .rev()
            .map(|hold| hold.head)
            .find(|&head| matches(head))
    }

    /// How many holds each tier has in `fleet`, by dispatch index.
    pub(crate) fn holds_by_tier(
        &self,
        fleet: usize,
    ) -> [usize; PriorityTier::DISPATCH_ORDER.len()] {
        let mut held = [0; PriorityTier::DISPATCH_ORDER.len()];
        for (head, _) in self.headrooms(fleet) {
            held[head.tier().dispatch_index()] += 1;
        }
        held
    }

    fn hold(&self, fleet: usize, head: QueueKey) -> Option<&HeadroomHold> {
        let holds = &self.by_fleet.get(fleet)?.holds;
        let position = holds.binary_search_by_key(&head, |hold| hold.head).ok()?;
        holds.get(position)
    }

    fn hold_mut(&mut self, fleet: usize, head: QueueKey) -> Option<&mut HeadroomHold> {
        let holds = &mut self.by_fleet.get_mut(fleet)?.holds;
        let position = holds.binary_search_by_key(&head, |hold| hold.head).ok()?;
        holds.get_mut(position)
    }

    /// Monotonic age of `head`'s hold in `fleet`, if it holds one.
    #[must_use]
    pub fn headroom_age(&self, fleet: usize, head: QueueKey, now: Tick) -> Option<Duration> {
        self.hold(fleet, head)
            .map(|hold| now.saturating_duration_since(hold.started_at))
    }

    /// Whether `head`'s hold in `fleet` is younger than `[actions.headroom] wait`: until then a
    /// higher tier may still use the held worker, after it the worker takes only its head.
    #[must_use]
    pub(crate) fn hold_is_young(&self, fleet: usize, head: QueueKey) -> bool {
        self.hold(fleet, head).is_some_and(|hold| {
            self.headroom_now < hold.started_at + self.headroom_tuning.wait.get()
        })
    }

    /// Monotonic ages of the holds of `tier` in `fleet`.
    pub fn headroom_ages(
        &self,
        fleet: usize,
        tier: PriorityTier,
        now: Tick,
    ) -> impl Iterator<Item = Duration> + '_ {
        self.by_fleet
            .get(fleet)
            .into_iter()
            .flat_map(|index| &index.holds)
            .filter(move |hold| hold.head.tier() == tier)
            .map(move |hold| now.saturating_duration_since(hold.started_at))
    }

    pub(crate) fn clear_headroom(&mut self, fleet: usize, head: QueueKey, reason: HeadroomRelease) {
        let Some(index) = self.by_fleet.get_mut(fleet) else {
            return;
        };
        let Ok(position) = index.holds.binary_search_by_key(&head, |hold| hold.head) else {
            return;
        };
        let hold = index.holds.remove(position);
        index.unpin(hold.worker);
        index.replan = true;
        if hold.shadow.is_some() {
            self.released_backfills.push(hold.worker);
        }
        let events = &mut self.headroom_events[head.tier().dispatch_index()];
        let count = match reason {
            HeadroomRelease::Dispatched => &mut events.dispatched,
            HeadroomRelease::Removed => &mut events.removed,
            HeadroomRelease::Ineligible => &mut events.ineligible,
            HeadroomRelease::Capacity => &mut events.capacity,
            HeadroomRelease::Displaced => &mut events.displaced,
        };
        *count = count.saturating_add(1);
    }

    /// Takes `head`'s hold off its worker without releasing it: re-planning displaced it with
    /// nowhere to go. Its backfill shadow goes, so the worker's leases are re-bounded.
    pub(crate) fn park_headroom(&mut self, fleet: usize, head: QueueKey) {
        let Some(index) = self.by_fleet.get_mut(fleet) else {
            return;
        };
        let Ok(position) = index.holds.binary_search_by_key(&head, |hold| hold.head) else {
            return;
        };
        let mut hold = index.holds.remove(position);
        index.unpin(hold.worker);
        index.replan = true;
        if hold.shadow.take().is_some() {
            self.released_backfills.push(hold.worker);
        }
        let position = index.parked.partition_point(|parked| parked.head < head);
        index.parked.insert(position, hold);
    }

    /// The first parked head in `fleet` after `after`.
    pub(crate) fn next_parked(&self, fleet: usize, after: Option<QueueKey>) -> Option<QueueKey> {
        let parked = &self.by_fleet.get(fleet)?.parked;
        let start = after.map_or(0, |after| parked.partition_point(|hold| hold.head <= after));
        parked.get(start).map(|hold| hold.head)
    }

    /// Returns `head`'s parked hold to `worker`, keeping when it started.
    pub(crate) fn unpark_headroom(
        &mut self,
        fleet: usize,
        head: QueueKey,
        worker: WorkerKey,
        drain: Option<Tick>,
    ) {
        let Some(index) = self.by_fleet.get_mut(fleet) else {
            return;
        };
        let Ok(position) = index.parked.binary_search_by_key(&head, |hold| hold.head) else {
            return;
        };
        let mut hold = index.parked.remove(position);
        hold.worker = worker;
        hold.drain = drain;
        let position = index.holds.partition_point(|held| held.head < head);
        index.holds.insert(position, hold);
        index.pin(worker, head);
    }

    /// Releases every hold still parked in `fleet` as displaced.
    pub(crate) fn release_parked(&mut self, fleet: usize) {
        let Some(index) = self.by_fleet.get_mut(fleet) else {
            return;
        };
        for hold in index.parked.drain(..) {
            let events = &mut self.headroom_events[hold.head.tier().dispatch_index()];
            events.displaced = events.displaced.saturating_add(1);
        }
    }

    pub(crate) fn set_headroom_tuning(
        &mut self,
        tuning: HeadroomTuning,
        backfill_cleanup_grace: Duration,
    ) {
        self.headroom_tuning = tuning;
        self.backfill_cleanup_grace = backfill_cleanup_grace;
    }

    pub(crate) fn backfill_cleanup_grace(&self) -> Duration {
        self.backfill_cleanup_grace
    }

    pub(crate) fn max_backfill_preemptions(&self) -> u32 {
        self.headroom_tuning.max_backfill_preemptions.get()
    }

    pub(crate) fn min_backfill_samples(&self) -> std::num::NonZeroU32 {
        self.headroom_tuning.min_backfill_samples
    }

    pub(crate) fn allows_backfill_credit(
        &self,
        fleet: usize,
        priority: i32,
        head: PriorityTier,
    ) -> bool {
        let tier = PriorityTier::from_priority(priority);
        if tier != head {
            return self.allows_dispatch_on_fleet(fleet, priority);
        }
        self.by_fleet
            .get(fleet)
            .is_some_and(|index| index.remaining[tier.dispatch_index()] > 1)
    }

    pub(crate) fn placement_tick(&self) -> Tick {
        self.headroom_now
    }

    /// Returns the projected shadow used for new grants, if known.
    #[must_use]
    pub fn backfill_shadow(&self, fleet: usize, head: QueueKey) -> Option<Tick> {
        match self.shadow(fleet, head)? {
            BackfillShadow::Active(shadow) => Some(shadow),
            BackfillShadow::Inherited(_) | BackfillShadow::Drained(_) => None,
        }
    }

    pub(crate) fn inherited_backfill_deadline(&self, fleet: usize, head: QueueKey) -> Option<Tick> {
        match self.shadow(fleet, head)? {
            BackfillShadow::Inherited(deadline) => Some(deadline),
            _ => None,
        }
    }

    /// Returns the latest permitted deadline of an outstanding lease for this hold.
    #[must_use]
    pub fn backfill_lease_bound(&self, fleet: usize, head: QueueKey) -> Option<Tick> {
        self.backfill_shadow(fleet, head)
            .or_else(|| self.inherited_backfill_deadline(fleet, head))
    }

    pub(crate) fn last_backfill_shadow(&self, fleet: usize, head: QueueKey) -> Option<Tick> {
        match self.shadow(fleet, head)? {
            BackfillShadow::Active(shadow) | BackfillShadow::Drained(shadow) => Some(shadow),
            BackfillShadow::Inherited(_) => None,
        }
    }

    fn shadow(&self, fleet: usize, head: QueueKey) -> Option<BackfillShadow> {
        self.hold(fleet, head)?.shadow
    }

    pub(crate) fn record_backfill_shadow(&mut self, fleet: usize, head: QueueKey, shadow: Tick) {
        if let Some(hold) = self.hold_mut(fleet, head)
            && matches!(hold.shadow, None | Some(BackfillShadow::Drained(_)))
        {
            hold.shadow = Some(BackfillShadow::Active(shadow));
        }
    }

    /// Forgets the backfill shadow of `head`'s holds after its reservation changed, so the next
    /// grant projects one for the new reservation; their workers' leases are re-bounded when the
    /// released backfills are flushed.
    pub(crate) fn reproject_backfill(&mut self, head: QueueKey) {
        for index in &mut self.by_fleet {
            let Ok(position) = index.holds.binary_search_by_key(&head, |hold| hold.head) else {
                continue;
            };
            index.replan = true;
            if let Some(hold) = index.holds.get_mut(position)
                && hold.shadow.take().is_some()
            {
                self.released_backfills.push(hold.worker);
            }
        }
    }

    pub(crate) fn record_inherited_backfill(
        &mut self,
        fleet: usize,
        head: QueueKey,
        deadline: Tick,
    ) {
        if let Some(hold) = self.hold_mut(fleet, head) {
            hold.shadow = Some(BackfillShadow::Inherited(deadline));
        }
    }

    pub(crate) fn retire_backfill_shadow(&mut self, fleet: usize, head: QueueKey) {
        if let Some(hold) = self.hold_mut(fleet, head) {
            hold.shadow = match hold.shadow {
                Some(BackfillShadow::Active(shadow)) => Some(BackfillShadow::Drained(shadow)),
                Some(BackfillShadow::Inherited(_)) => None,
                other => other,
            };
        }
    }

    pub(crate) fn take_released_backfill(&mut self) -> Option<WorkerKey> {
        self.released_backfills.pop()
    }

    pub(crate) fn headroom_deadline(&self) -> Option<Tick> {
        let aging = self
            .by_fleet
            .iter()
            .flat_map(|fleet| fleet.age_check_at.iter().flatten().copied());
        let grace = self.headroom_tuning.overdue_horizon.get();
        let drains = self
            .by_fleet
            .iter()
            .flat_map(|fleet| &fleet.holds)
            .filter_map(|hold| hold.drain)
            .map(|drain| drain + grace);
        aging.chain(drains).min()
    }

    /// Whether `fleet`'s holds are due a re-plan, clearing the request: a hold left or a holder's
    /// reservation changed since the last one, or a held worker overran its projected drain by
    /// the overdue horizon. Capacity released on the fleet's workers is the registry's to report.
    pub(crate) fn take_replan(&mut self, fleet: usize) -> bool {
        let grace = self.headroom_tuning.overdue_horizon.get();
        let now = self.headroom_now;
        let Some(index) = self.by_fleet.get_mut(fleet) else {
            return false;
        };
        let overdue = index
            .holds
            .iter()
            .any(|hold| hold.drain.is_some_and(|drain| drain + grace <= now));
        mem::take(&mut index.replan) || overdue
    }

    /// Counts one entry a placement scan evaluated in `segment`.
    pub(crate) fn count_scan_entry(&mut self, segment: crate::ScanSegment, placed: bool) {
        let counts = &mut self.scan_counts[segment as usize];
        if placed {
            counts.placed += 1;
        } else {
            counts.blocked += 1;
        }
    }

    /// Drains the entries counted per scan segment since the last call, head segment first.
    pub(crate) fn take_scan_counts(&mut self) -> [ScanCounts; 2] {
        std::mem::take(&mut self.scan_counts)
    }

    pub(crate) fn take_headroom_events(
        &mut self,
    ) -> [HeadroomEvents; PriorityTier::DISPATCH_ORDER.len()] {
        std::mem::take(&mut self.headroom_events)
    }

    pub(crate) fn advance_headroom(&mut self, now: Tick) {
        self.headroom_now = self.headroom_now.max(now);
    }

    /// Whether an action queued at `queued_at` has waited `[actions.headroom] wait`.
    pub(crate) fn has_aged(&self, queued_at: Tick) -> bool {
        queued_at + self.headroom_tuning.wait.get() <= self.headroom_now
    }

    /// Schedules a hold check in `fleet` for when a blocked action of `tier` queued at
    /// `queued_at` ages, unless an earlier one is pending.
    pub(crate) fn note_unaged(&mut self, fleet: usize, tier: PriorityTier, queued_at: Tick) {
        let ready = queued_at + self.headroom_tuning.wait.get();
        let now = self.headroom_now;
        if let Some(index) = self.by_fleet.get_mut(fleet) {
            let check = &mut index.age_check_at[tier.dispatch_index()];
            if check.is_none_or(|at| at <= now || ready < at) {
                *check = Some(ready);
            }
        }
    }

    pub(crate) fn fulfill_headroom(&mut self, entry: QueueKey, candidates: FleetSet) {
        for fleet in candidates {
            self.clear_headroom(fleet, entry, HeadroomRelease::Dispatched);
        }
    }

    /// Returns whether `fleet` can accept cross-fleet work of `priority` without bypassing
    /// its own credited fair-share tiers.
    pub(crate) fn allows_dispatch_on_fleet(&self, fleet: usize, priority: i32) -> bool {
        let Some(index) = self.by_fleet.get(fleet) else {
            return false;
        };
        let tier = PriorityTier::from_priority(priority).dispatch_index();
        index.remaining[tier] > 0
            || index
                .tiers
                .iter()
                .enumerate()
                .all(|(i, entries)| entries.is_empty() || index.remaining[i] == 0)
    }

    /// Returns whether a direct arrival may claim an eager hold without skipping its queue prefix.
    pub(crate) fn is_eager_head(&self, fleet: usize, entry: QueueKey) -> bool {
        let Some(index) = self.by_fleet.get(fleet) else {
            return false;
        };
        if entry.tier().is_gate() && self.headroom(fleet).is_some() {
            return index.tiers[entry.tier().dispatch_index()].first() == Some(&entry);
        }
        index
            .ordered_tiers()
            .into_iter()
            .find_map(|tier| index.tiers[tier].first().copied())
            == Some(entry)
    }

    /// Installs `entry`'s hold on `worker`, projected to drain at `drain`, without renewing an
    /// existing one.
    pub(crate) fn hold_headroom(
        &mut self,
        fleet: usize,
        entry: QueueKey,
        worker: WorkerKey,
        drain: Option<Tick>,
    ) {
        let Some(index) = self.by_fleet.get_mut(fleet) else {
            return;
        };
        let position = index.holds.partition_point(|hold| hold.head < entry);
        if index
            .holds
            .get(position)
            .is_some_and(|hold| hold.head == entry)
        {
            return;
        }
        index.holds.insert(
            position,
            HeadroomHold {
                head: entry,
                worker,
                started_at: self.headroom_now,
                shadow: None,
                drain,
            },
        );
        index.pin(worker, entry);
        let events = &mut self.headroom_events[entry.tier().dispatch_index()];
        events.started = events.started.saturating_add(1);
    }

    /// Moves `head`'s hold to `worker`, keeping its age. Leases on the old worker lose their
    /// holder.
    pub(crate) fn move_headroom(
        &mut self,
        fleet: usize,
        head: QueueKey,
        worker: WorkerKey,
        drain: Option<Tick>,
    ) {
        let Some(previous) = self.relocate(fleet, head, worker, drain) else {
            return;
        };
        if let Some(index) = self.by_fleet.get_mut(fleet) {
            index.unpin(previous);
            index.pin(worker, head);
        }
        let events = &mut self.headroom_events[head.tier().dispatch_index()];
        events.repinned = events.repinned.saturating_add(1);
    }

    /// Gives `older` the worker `younger` pins and `younger` the one `older` pinned, keeping both
    /// ages. Leases on either worker lose their holder. A swap within a tier counts as
    /// compressed; a Gate head trading with a lower tier counts as a move of each.
    pub(crate) fn swap_headroom(
        &mut self,
        fleet: usize,
        older: (QueueKey, Option<Tick>),
        younger: (QueueKey, Option<Tick>),
    ) {
        let (Some(older_worker), Some(younger_worker)) =
            (self.held_by(fleet, older.0), self.held_by(fleet, younger.0))
        else {
            return;
        };
        self.relocate(fleet, older.0, younger_worker, older.1);
        self.relocate(fleet, younger.0, older_worker, younger.1);
        if let Some(index) = self.by_fleet.get_mut(fleet) {
            index.unpin(older_worker);
            index.unpin(younger_worker);
            index.pin(younger_worker, older.0);
            index.pin(older_worker, younger.0);
        }
        if older.0.tier() == younger.0.tier() {
            let events = &mut self.headroom_events[older.0.tier().dispatch_index()];
            events.compressed = events.compressed.saturating_add(1);
            return;
        }
        for head in [older.0, younger.0] {
            let events = &mut self.headroom_events[head.tier().dispatch_index()];
            events.repinned = events.repinned.saturating_add(1);
        }
    }

    /// Points `head`'s hold at `worker`, leaving the worker index to the caller; returns the
    /// worker it pinned before.
    fn relocate(
        &mut self,
        fleet: usize,
        head: QueueKey,
        worker: WorkerKey,
        drain: Option<Tick>,
    ) -> Option<WorkerKey> {
        let index = self.by_fleet.get_mut(fleet)?;
        let position = index
            .holds
            .binary_search_by_key(&head, |hold| hold.head)
            .ok()?;
        let hold = index.holds.get_mut(position)?;
        let previous = mem::replace(&mut hold.worker, worker);
        hold.drain = drain;
        let had_shadow = hold.shadow.take().is_some();
        if had_shadow {
            self.released_backfills.push(previous);
        }
        Some(previous)
    }

    /// Sets when `head`'s pinned worker is next projected to drain; `None` stops re-pin checks.
    pub(crate) fn set_headroom_drain(&mut self, fleet: usize, head: QueueKey, drain: Option<Tick>) {
        if let Some(hold) = self.hold_mut(fleet, head) {
            hold.drain = drain;
        }
    }

    /// Where the resume segment of the next scan of `fleet` continues, per tier.
    pub(crate) fn scan_cursor(&self, fleet: usize) -> ScanCursor {
        self.by_fleet
            .get(fleet)
            .map_or(NO_CURSOR, |index| index.resume)
    }

    /// Records where the resume segment of a scan of `fleet` stopped, or clears the cursor.
    pub(crate) fn set_scan_cursor(&mut self, fleet: usize, cursor: ScanCursor) {
        if let Some(index) = self.by_fleet.get_mut(fleet) {
            index.resume = cursor;
        }
    }

    /// Starts the next scan after the tier that exhausted the inspection budget.
    pub(crate) fn yield_scan(&mut self, fleet: usize, priority: i32) {
        if let Some(index) = self.by_fleet.get_mut(fleet) {
            index.yield_scan(priority);
        }
    }

    /// Resumes each tier independently, visiting tiers in this fleet's dispatch order.
    pub(crate) fn fleet_next_for_dispatch(
        &self,
        fleet: usize,
        previous: &[Option<QueueKey>; PriorityTier::DISPATCH_ORDER.len()],
    ) -> Option<QueueKey> {
        self.by_fleet.get(fleet)?.next_entry(previous)
    }

    /// Charges only committed assignments, to the fleet that actually runs them.
    pub(crate) fn record_dispatch(&mut self, fleet: usize, priority: i32) {
        if let Some(index) = self.by_fleet.get_mut(fleet) {
            index.record_dispatch(priority);
        }
    }

    /// Iterates over queued operations eligible for `fleet` in priority/sequence order.
    #[must_use]
    pub fn fleet_iter(&self, fleet: usize) -> Option<impl Iterator<Item = QueueKey> + '_> {
        self.by_fleet.get(fleet).map(FleetQueue::iter)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::Slab;

    fn test_key(slab: &mut Slab<u8>, tag: u8) -> OperationKey {
        let (index, generation) = slab.insert(tag).expect("slab insert");
        OperationKey::from_raw(index, generation)
    }

    #[test]
    fn orders_by_higher_priority_then_oldest_seq() {
        let mut slab = Slab::new();
        let k_low = test_key(&mut slab, 1);
        let k_mid_old = test_key(&mut slab, 2);
        let k_mid_new = test_key(&mut slab, 3);
        let k_gate = test_key(&mut slab, 4);
        let k_neg = test_key(&mut slab, 5);

        let fleets = FleetSet::try_from_indices([0, 2]).expect("valid fleets");
        let mut queue = OperationQueue::new(3).expect("valid fleet count");
        queue.enqueue(k_neg, fleets, -50, 1);
        queue.enqueue(k_low, fleets, 0, 2);
        queue.enqueue(k_mid_new, fleets, 100, 4);
        queue.enqueue(k_mid_old, fleets, 100, 3);
        queue.enqueue(k_gate, fleets, 200, 5);

        let expected = [
            QueueKey::new(200, 5, k_gate),
            QueueKey::new(100, 3, k_mid_old),
            QueueKey::new(100, 4, k_mid_new),
            QueueKey::new(0, 2, k_low),
            QueueKey::new(-50, 1, k_neg),
        ];

        let global: Vec<_> = queue.global_iter().collect();
        assert_eq!(global, expected);

        let f0: Vec<_> = queue.fleet_iter(0).expect("fleet 0").collect();
        let f1: Vec<_> = queue.fleet_iter(1).expect("fleet 1").collect();
        let f2: Vec<_> = queue.fleet_iter(2).expect("fleet 2").collect();
        assert_eq!(f0, expected);
        assert!(f1.is_empty());
        assert_eq!(f2, expected);
    }

    #[test]
    fn tier_len_counts_each_fleet_and_tier_separately() {
        let mut slab = Slab::new();
        let mut queue = OperationQueue::new(2).expect("queue");
        let both = FleetSet::try_from_indices([0, 1]).expect("fleets");
        let first = FleetSet::try_from_indices([0]).expect("fleet");
        queue.enqueue(test_key(&mut slab, 1), both, 200, 1);
        queue.enqueue(test_key(&mut slab, 2), first, 200, 2);
        queue.enqueue(test_key(&mut slab, 3), first, 0, 3);

        let counts = |fleet| PriorityTier::DISPATCH_ORDER.map(|tier| queue.tier_len(fleet, tier));
        assert_eq!(counts(0), [2, 0, 1]);
        assert_eq!(counts(1), [1, 0, 0]);
        assert_eq!(counts(9), [0, 0, 0], "an unknown fleet is empty");
    }

    #[test]
    fn promote_reindexes_keeping_original_seq() {
        let mut slab = Slab::new();
        let first = test_key(&mut slab, 1);
        let second = test_key(&mut slab, 2);
        let third = test_key(&mut slab, 3);

        let fleets = FleetSet::try_from_indices([0]).expect("valid fleet");
        let mut queue = OperationQueue::new(1).expect("valid queue");
        queue.enqueue(first, fleets, 100, 1);
        queue.enqueue(second, fleets, 0, 2);
        queue.enqueue(third, fleets, 100, 3);

        assert!(queue.promote(second, fleets, 0, 100, 2));
        let ordered: Vec<_> = queue.global_iter().map(|entry| entry.key).collect();
        // `second` had seq=2, so at priority 100 it sits between `first` (seq=1) and `third` (seq=3).
        assert_eq!(ordered, [first, second, third]);
    }

    #[test]
    fn update_candidates_moves_only_affected_fleet_indices() {
        let mut slab = Slab::new();
        let op = test_key(&mut slab, 1);
        let old = FleetSet::try_from_indices([0, 1]).expect("old");
        let new = FleetSet::try_from_indices([1, 2]).expect("new");
        let mut queue = OperationQueue::new(3).expect("queue");
        queue.enqueue(op, old, 100, 7);
        queue.update_candidates(op, old, new, 100, 7);

        assert_eq!(queue.len(), 1);
        assert_eq!(queue.fleet_len(0), 0);
        assert_eq!(queue.fleet_len(1), 1);
        assert_eq!(queue.fleet_len(2), 1);
        assert!(
            queue
                .fleet_next_for_dispatch(0, &[None; PriorityTier::DISPATCH_ORDER.len()])
                .is_none()
        );
        assert_eq!(
            queue
                .fleet_next_for_dispatch(2, &[None; PriorityTier::DISPATCH_ORDER.len()])
                .expect("new candidate")
                .key,
            op
        );
    }

    fn dispatch_next(queue: &mut OperationQueue, fleet: usize) -> QueueKey {
        let entry = queue
            .fleet_next_for_dispatch(fleet, &[None; PriorityTier::DISPATCH_ORDER.len()])
            .expect("queued operation");
        let candidates = FleetSet::try_from_indices([fleet]).expect("fleet");
        queue.record_dispatch(fleet, entry.priority.0);
        assert!(queue.dequeue(entry.key, candidates, entry.priority.0, entry.seq));
        queue.enqueue(entry.key, candidates, entry.priority.0, entry.seq);
        entry
    }

    #[test]
    fn dispatch_share_is_independent_for_each_fleet() {
        let mut slab = Slab::new();
        let mut queue = OperationQueue::new(2).expect("queue");
        for fleet in 0..2 {
            let candidates = FleetSet::try_from_indices([fleet]).expect("fleet");
            for (seq, priority) in [200, 200, 10, 10].into_iter().enumerate() {
                let key = test_key(&mut slab, 0);
                queue.enqueue(
                    key,
                    candidates,
                    priority,
                    u64::try_from(seq).expect("sequence"),
                );
            }
        }
        for _ in 0..10 {
            assert_eq!(dispatch_next(&mut queue, 0).priority.0, 200);
        }
        for _ in 0..10 {
            assert_eq!(dispatch_next(&mut queue, 1).priority.0, 200);
        }
        assert_eq!(dispatch_next(&mut queue, 0).priority.0, 10);
        assert_eq!(dispatch_next(&mut queue, 1).priority.0, 10);
    }

    #[test]
    fn blocked_tier_inspection_and_exceptional_dispatch_preserve_fair_turn() {
        let mut slab = Slab::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let candidates = FleetSet::try_from_indices([0]).expect("fleet");
        let mut skipped = [None; PriorityTier::DISPATCH_ORDER.len()];
        for (seq, priority) in [200, 200, 100, 100, 10, 10].into_iter().enumerate() {
            let key = test_key(&mut slab, 0);
            let entry = QueueKey::new(priority, u64::try_from(seq).expect("sequence"), key);
            queue.enqueue(key, candidates, priority, entry.seq);
            if priority != 200 {
                skipped[PriorityTier::from_priority(priority).dispatch_index()] = Some(entry);
            }
        }
        for _ in 0..10 {
            assert_eq!(dispatch_next(&mut queue, 0).priority.0, 200);
        }
        for _ in 0..21 {
            let gate = queue
                .fleet_next_for_dispatch(0, &skipped)
                .expect("work-conserving Gate");
            assert_eq!(gate.priority.0, 200);
            assert_eq!(
                queue
                    .fleet_next_for_dispatch(0, &[None; PriorityTier::DISPATCH_ORDER.len()])
                    .expect("fair turn")
                    .priority
                    .0,
                100
            );
            queue.record_dispatch(0, 200);
        }
        assert_eq!(dispatch_next(&mut queue, 0).priority.0, 100);
        assert_eq!(dispatch_next(&mut queue, 0).priority.0, 100);
        assert_eq!(dispatch_next(&mut queue, 0).priority.0, 100);
        assert_eq!(dispatch_next(&mut queue, 0).priority.0, 10);
        for _ in 0..10 {
            assert_eq!(dispatch_next(&mut queue, 0).priority.0, 200);
        }
        assert_eq!(dispatch_next(&mut queue, 0).priority.0, 100);
    }

    #[test]
    fn blocked_cursor_rotates_runnable_backfill_tiers_across_rounds() {
        let mut slab = Slab::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let candidates = FleetSet::try_from_indices([0]).expect("fleet");
        let mut gate_skipped = [None; PriorityTier::DISPATCH_ORDER.len()];
        for (seq, priority) in [200, 200, 100, 100, 10, 10].into_iter().enumerate() {
            let key = test_key(&mut slab, 0);
            let entry = QueueKey::new(priority, u64::try_from(seq).expect("sequence"), key);
            queue.enqueue(key, candidates, priority, entry.seq);
            if priority == 200 {
                gate_skipped[PriorityTier::Gate.dispatch_index()] = Some(entry);
            }
        }
        let mut backfill = Vec::new();
        for _ in 0..12 {
            let entry = queue
                .fleet_next_for_dispatch(0, &gate_skipped)
                .expect("backfill");
            queue.record_dispatch(0, entry.priority.0);
            backfill.push(entry.priority.0);
        }
        assert_eq!(
            backfill,
            vec![100, 100, 100, 10, 100, 100, 100, 10, 100, 100, 100, 10]
        );
        for _ in 0..10 {
            assert_eq!(dispatch_next(&mut queue, 0).priority.0, 200);
        }
        assert_eq!(dispatch_next(&mut queue, 0).priority.0, 100);
    }

    #[test]
    fn cross_tier_promotion_leaves_no_stale_entries_in_candidate_fleets() {
        let mut slab = Slab::new();
        let promoted = test_key(&mut slab, 1);
        let gate = test_key(&mut slab, 2);
        let candidates = FleetSet::try_from_indices([0, 1]).expect("fleets");
        let mut queue = OperationQueue::new(2).expect("queue");
        queue.enqueue(promoted, candidates, 10, 1);
        queue.enqueue(gate, candidates, 200, 2);
        assert!(queue.promote(promoted, candidates, 10, 250, 1));
        for fleet in 0..2 {
            assert_eq!(queue.fleet_len(fleet), 2);
            assert_eq!(
                queue.fleet_iter(fleet).expect("fleet").collect::<Vec<_>>(),
                queue.global_iter().collect::<Vec<_>>()
            );
            assert_eq!(
                queue
                    .fleet_next_for_dispatch(fleet, &[None; PriorityTier::DISPATCH_ORDER.len()])
                    .expect("promoted")
                    .key,
                promoted
            );
        }
        assert!(queue.dequeue(promoted, candidates, 250, 1));
        assert!(queue.dequeue(gate, candidates, 200, 2));
        for fleet in 0..2 {
            assert_eq!(queue.fleet_len(fleet), 0);
            assert!(
                queue
                    .fleet_next_for_dispatch(fleet, &[None; PriorityTier::DISPATCH_ORDER.len()])
                    .is_none()
            );
        }
        assert!(queue.is_empty());
    }

    #[test]
    fn emptied_fleet_restarts_at_highest_tier() {
        let mut slab = Slab::new();
        let candidates = FleetSet::try_from_indices([0]).expect("fleet");
        let mut queue = OperationQueue::new(1).expect("queue");
        let keys: Vec<_> = (0..4).map(|tag| test_key(&mut slab, tag)).collect();
        for (&key, priority) in keys.iter().zip([200, 200, 100, 10]) {
            queue.enqueue(key, candidates, priority, key.index().into());
        }
        for _ in 0..11 {
            dispatch_next(&mut queue, 0);
        }
        let entries: Vec<_> = queue.global_iter().collect();
        for entry in entries {
            assert!(queue.dequeue(entry.key, candidates, entry.priority.0, entry.seq));
        }
        for (&key, priority) in keys.iter().zip([10, 100, 200, 250]) {
            queue.enqueue(key, candidates, priority, key.index().into());
        }
        assert_eq!(dispatch_next(&mut queue, 0).priority.0, 250);
    }

    #[test]
    fn rejects_excessive_fleet_count() {
        assert!(OperationQueue::new(MAX_FLEETS + 1).is_err());
    }
}
