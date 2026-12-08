use gang_clock::Tick;
use gang_spi::PendingReason;

use crate::operations::{Operation, OperationKey, Operations};
use crate::qos::PriorityTier;
use crate::queue::QueueKey;
use crate::workers::WorkerKey;

/// How much of an operation's candidate fleets an evaluation of it covered. Only an evaluation
/// that covered all of them says why the operation cannot be placed: a fleet scan sees the
/// candidates up to its own fleet and a worker scan sees one worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Coverage {
    /// Every candidate fleet.
    All,
    /// Some of them.
    Part,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Block {
    NoFittingWorker,
    Disk,
    CpuSaturation,
    NoTierCredit,
    HeldBy { head: QueueKey, worker: WorkerKey },
    BeyondScanLimit,
}

impl Block {
    /// Whether this placement failed for capacity: no worker had the room, disk or CPU for it,
    /// as opposed to a hold or tier credit standing in the way.
    pub(crate) const fn is_capacity(self) -> bool {
        matches!(
            self,
            Self::NoFittingWorker | Self::Disk | Self::CpuSaturation
        )
    }

    pub(crate) const LABELS: [&'static str; 6] = [
        "no_fitting_worker",
        "disk",
        "cpu_saturation",
        "no_tier_credit",
        "held_by",
        "beyond_scan_limit",
    ];

    pub(crate) const fn label(self) -> &'static str {
        Self::LABELS[self.index()]
    }

    pub(crate) const fn index(self) -> usize {
        match self {
            Self::NoFittingWorker => 0,
            Self::Disk => 1,
            Self::CpuSaturation => 2,
            Self::NoTierCredit => 3,
            Self::HeldBy { .. } => 4,
            Self::BeyondScanLimit => 5,
        }
    }

    pub(crate) fn prefer(self, other: Self) -> Self {
        if other.index() > self.index() {
            other
        } else {
            self
        }
    }

    pub(crate) fn reason(self, operations: &Operations) -> Option<PendingReason> {
        Some(match self {
            Self::NoFittingWorker => PendingReason::NoFittingWorker,
            Self::Disk => PendingReason::Disk,
            Self::CpuSaturation => PendingReason::CpuSaturation,
            Self::NoTierCredit => PendingReason::NoTierCredit,
            Self::HeldBy { head, .. } => PendingReason::HeldBy {
                operation: operations.get(head.key)?.name.clone(),
            },
            Self::BeyondScanLimit => PendingReason::BeyondScanLimit,
        })
    }
}

/// When the oldest action queued for one tier and pending reason was queued.
///
/// It is either exact or unknown, never a value that has stopped being true: when the action
/// that defined it leaves, the cell is [`Unknown`](Self::Unknown) until a walk of the queue
/// repairs it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OldestQueued {
    /// No action is queued.
    #[default]
    Empty,
    /// The oldest was queued at this tick.
    Since(Tick),
    /// Actions are queued, but when the oldest was is not tracked.
    Unknown,
}

/// The number of tiers times the number of pending reasons: the cells of
/// [`OperationQueue::pending_cells`](crate::OperationQueue::pending_cells).
pub const PENDING_CELLS: usize = PriorityTier::DISPATCH_ORDER.len() * Block::LABELS.len();

type Counts = [[u64; Block::LABELS.len()]; PriorityTier::DISPATCH_ORDER.len()];
type Oldest = [[OldestQueued; Block::LABELS.len()]; PriorityTier::DISPATCH_ORDER.len()];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScanStamp {
    fleet: usize,
    epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PendingBlock {
    reason: Block,
    scan: Option<ScanStamp>,
}

#[derive(Debug, Clone, Default)]
struct PendingScan {
    epoch: u64,
    counts: Counts,
}

#[derive(Debug, Clone)]
pub(crate) struct Pending {
    scans: Vec<PendingScan>,
    counts: Counts,
    oldest: Oldest,
    /// Operations whose reason class changed, until the scheduler drains them into effects.
    pub(crate) transitions: Vec<(OperationKey, Block)>,
    pub(crate) revision: u64,
}

impl Pending {
    pub(crate) fn new(fleets: usize) -> Self {
        Self {
            scans: vec![PendingScan::default(); fleets],
            counts: Counts::default(),
            oldest: Oldest::default(),
            transitions: Vec::new(),
            revision: 0,
        }
    }

    pub(crate) fn begin_scan(&mut self, fleet: usize) {
        let Some(scan) = self.scans.get_mut(fleet) else {
            return;
        };
        scan.epoch = scan.epoch.wrapping_add(1);
        let mut changed = false;
        for ((totals, oldest), counts) in self
            .counts
            .iter_mut()
            .zip(self.oldest.iter_mut())
            .zip(std::mem::take(&mut scan.counts))
        {
            for (index, count) in counts.into_iter().enumerate() {
                if count != 0 {
                    totals[index] -= count;
                    totals[Block::BeyondScanLimit.index()] += count;
                    oldest[index] = if totals[index] == 0 {
                        OldestQueued::Empty
                    } else {
                        OldestQueued::Unknown
                    };
                    oldest[Block::BeyondScanLimit.index()] = OldestQueued::Unknown;
                    changed = true;
                }
            }
        }
        if changed {
            self.revision = self.revision.wrapping_add(1);
        }
    }

    fn reason(&self, block: PendingBlock) -> Block {
        match block.scan {
            Some(stamp) if self.scans[stamp.fleet].epoch != stamp.epoch => Block::BeyondScanLimit,
            _ => block.reason,
        }
    }

    pub(crate) fn get(&self, op: &Operation) -> Option<Block> {
        op.pending_block.map(|block| self.reason(block))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn scan_epoch(&self, fleet: usize) -> u64 {
        self.scans.get(fleet).map_or(0, |scan| scan.epoch)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn current_scan_fleet(&self, op: &Operation) -> Option<usize> {
        let stamp = op.pending_block?.scan?;
        (self.scans.get(stamp.fleet)?.epoch == stamp.epoch).then_some(stamp.fleet)
    }

    /// Records why `op` could not be placed, returning whether that is a different reason class
    /// from the last one reported for its wait in the queue. Clearing a block, as a promotion or
    /// a refit does, does not forget what was reported, and a reason that only went stale,
    /// because a scan did not reach the operation, is not a change.
    pub(crate) fn set(
        &mut self,
        op: &mut Operation,
        block: Option<Block>,
        fleet: Option<usize>,
    ) -> bool {
        let stamp = fleet.and_then(|fleet| {
            self.scans.get(fleet).map(|scan| ScanStamp {
                fleet,
                epoch: scan.epoch,
            })
        });
        let next = block.map(|reason| PendingBlock {
            reason,
            scan: stamp,
        });
        let previous = std::mem::replace(&mut op.pending_block, next);
        if previous == next {
            return false;
        }
        let recorded_class = block.is_some_and(|block| {
            let changed = op.reported_reason != Some(block.index());
            op.reported_reason = Some(block.index());
            changed
        });
        let tier = PriorityTier::from_priority(op.priority).dispatch_index();
        let previous_reason = previous.map(|block| self.reason(block));
        let moved = previous_reason.map(Block::index) != block.map(Block::index);
        if let Some(reason) = previous_reason {
            self.counts[tier][reason.index()] -= 1;
            if moved {
                self.leave(tier, reason.index(), op.queued_at.tick);
            }
        }
        if let Some(stamp) = previous.and_then(|block| block.scan)
            && self.scans[stamp.fleet].epoch == stamp.epoch
            && let Some(reason) = previous_reason
        {
            self.scans[stamp.fleet].counts[tier][reason.index()] -= 1;
        }
        if let Some(reason) = block {
            self.counts[tier][reason.index()] += 1;
            if moved {
                self.join(tier, reason.index(), op.queued_at.tick);
            }
            if let Some(stamp) = stamp {
                self.scans[stamp.fleet].counts[tier][reason.index()] += 1;
            }
        }
        if moved {
            self.revision = self.revision.wrapping_add(1);
        }
        recorded_class
    }

    fn join(&mut self, tier: usize, reason: usize, queued_at: Tick) {
        let cell = &mut self.oldest[tier][reason];
        *cell = match *cell {
            OldestQueued::Empty => OldestQueued::Since(queued_at),
            OldestQueued::Since(oldest) => OldestQueued::Since(oldest.min(queued_at)),
            OldestQueued::Unknown => OldestQueued::Unknown,
        };
    }

    fn leave(&mut self, tier: usize, reason: usize, queued_at: Tick) {
        let empty = self.counts[tier][reason] == 0;
        let cell = &mut self.oldest[tier][reason];
        *cell = match *cell {
            _ if empty => OldestQueued::Empty,
            OldestQueued::Since(oldest) if queued_at <= oldest => OldestQueued::Unknown,
            known => known,
        };
    }

    /// Whether any cell needs [`repair`](Self::repair).
    pub(crate) fn has_unknown(&self) -> bool {
        self.oldest
            .iter()
            .flatten()
            .any(|cell| *cell == OldestQueued::Unknown)
    }

    /// Makes every unknown cell exact again from `queued`, which walks the whole queue.
    pub(crate) fn repair<'a>(&mut self, queued: impl Iterator<Item = &'a Operation>) {
        let mut found = Oldest::default();
        for op in queued {
            let Some(block) = self.get(op) else {
                continue;
            };
            let tier = PriorityTier::from_priority(op.priority).dispatch_index();
            let queued_at = op.queued_at.tick;
            let cell = &mut found[tier][block.index()];
            *cell = match *cell {
                OldestQueued::Since(oldest) => OldestQueued::Since(oldest.min(queued_at)),
                _ => OldestQueued::Since(queued_at),
            };
        }
        let mut repaired = false;
        for (cells, found) in self.oldest.iter_mut().zip(found) {
            for (cell, found) in cells.iter_mut().zip(found) {
                if *cell == OldestQueued::Unknown {
                    *cell = found;
                    repaired = true;
                }
            }
        }
        if repaired {
            self.revision = self.revision.wrapping_add(1);
        }
    }

    /// Every tier and reason with how many actions are queued and when the oldest was.
    pub(crate) fn cells(
        &self,
    ) -> impl Iterator<Item = (PriorityTier, &'static str, u64, OldestQueued)> + '_ {
        PriorityTier::DISPATCH_ORDER
            .into_iter()
            .flat_map(move |tier| {
                let index = tier.dispatch_index();
                Block::LABELS
                    .into_iter()
                    .zip(self.counts[index].into_iter().zip(self.oldest[index]))
                    .map(move |(reason, (count, oldest))| (tier, reason, count, oldest))
            })
    }
}
