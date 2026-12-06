use gang_clock::Tick;
use gang_spi::PendingReason;

use crate::operations::{Operation, Operations};
use crate::qos::PriorityTier;
use crate::queue::QueueKey;
use crate::workers::WorkerKey;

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
    pub(crate) const LABELS: [&'static str; 6] = [
        "no_fitting_worker",
        "disk",
        "cpu_saturation",
        "no_tier_credit",
        "held_by",
        "beyond_scan_limit",
    ];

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

/// Queued operations by priority tier and pending reason, with when the oldest of each queued.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PendingSnapshot {
    counts: Counts,
    oldest: [[Option<Tick>; Block::LABELS.len()]; PriorityTier::DISPATCH_ORDER.len()],
}

impl PendingSnapshot {
    /// Every tier and reason with its queued count and the tick the oldest of them queued at.
    pub fn iter(
        &self,
    ) -> impl Iterator<Item = (PriorityTier, &'static str, u64, Option<Tick>)> + '_ {
        PriorityTier::DISPATCH_ORDER
            .into_iter()
            .flat_map(move |tier| {
                let index = tier.dispatch_index();
                Block::LABELS
                    .into_iter()
                    .enumerate()
                    .map(move |(reason, label)| {
                        (
                            tier,
                            label,
                            self.counts[index][reason],
                            self.oldest[index][reason],
                        )
                    })
            })
    }
}

type Counts = [[u64; Block::LABELS.len()]; PriorityTier::DISPATCH_ORDER.len()];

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
    pub(crate) revision: u64,
}

impl Pending {
    pub(crate) fn new(fleets: usize) -> Self {
        Self {
            scans: vec![PendingScan::default(); fleets],
            counts: Counts::default(),
            revision: 0,
        }
    }

    pub(crate) fn begin_scan(&mut self, fleet: usize) {
        let Some(scan) = self.scans.get_mut(fleet) else {
            return;
        };
        scan.epoch = scan.epoch.wrapping_add(1);
        let mut changed = false;
        for (totals, counts) in self.counts.iter_mut().zip(std::mem::take(&mut scan.counts)) {
            for (index, count) in counts.into_iter().enumerate() {
                if count != 0 {
                    totals[index] -= count;
                    totals[Block::BeyondScanLimit.index()] += count;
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

    pub(crate) fn set(&mut self, op: &mut Operation, block: Option<Block>, fleet: Option<usize>) {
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
            return;
        }
        let tier = PriorityTier::from_priority(op.priority).dispatch_index();
        let previous_reason = previous.map(|block| self.reason(block));
        if let Some(reason) = previous_reason {
            self.counts[tier][reason.index()] -= 1;
        }
        if let Some(stamp) = previous.and_then(|block| block.scan)
            && self.scans[stamp.fleet].epoch == stamp.epoch
            && let Some(reason) = previous_reason
        {
            self.scans[stamp.fleet].counts[tier][reason.index()] -= 1;
        }
        if let Some(reason) = block {
            self.counts[tier][reason.index()] += 1;
            if let Some(stamp) = stamp {
                self.scans[stamp.fleet].counts[tier][reason.index()] += 1;
            }
        }
        if previous_reason.map(Block::index) != block.map(Block::index) {
            self.revision = self.revision.wrapping_add(1);
        }
    }

    /// Counts `queued` by tier and reason as `get` reports them now, remembering when the oldest
    /// of each was queued.
    pub(crate) fn snapshot<'a>(
        &self,
        queued: impl Iterator<Item = &'a Operation>,
    ) -> PendingSnapshot {
        let mut snapshot = PendingSnapshot::default();
        for op in queued {
            let Some(block) = self.get(op) else {
                continue;
            };
            let tier = PriorityTier::from_priority(op.priority).dispatch_index();
            let reason = block.index();
            snapshot.counts[tier][reason] += 1;
            let oldest = &mut snapshot.oldest[tier][reason];
            let queued_at = op.queued_since.tick;
            *oldest = Some(oldest.map_or(queued_at, |tick| tick.min(queued_at)));
        }
        snapshot
    }

    pub(crate) fn counts(&self) -> impl Iterator<Item = (PriorityTier, &'static str, u64)> + '_ {
        PriorityTier::DISPATCH_ORDER
            .into_iter()
            .flat_map(move |tier| {
                Block::LABELS
                    .into_iter()
                    .zip(self.counts[tier.dispatch_index()])
                    .map(move |(reason, count)| (tier, reason, count))
            })
    }
}
