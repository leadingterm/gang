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
    const LABELS: [&'static str; 6] = [
        "no_fitting_worker",
        "disk",
        "cpu_saturation",
        "no_tier_credit",
        "held_by",
        "beyond_scan_limit",
    ];

    const fn index(self) -> usize {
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

#[derive(Debug, Clone, Default)]
pub(crate) struct Pending {
    counts: [[u64; Block::LABELS.len()]; PriorityTier::DISPATCH_ORDER.len()],
    pub(crate) revision: u64,
}

impl Pending {
    pub(crate) fn set(&mut self, op: &mut Operation, block: Option<Block>) {
        let previous = std::mem::replace(&mut op.pending_block, block);
        if previous.map(Block::index) == block.map(Block::index) {
            return;
        }
        let counts = &mut self.counts[PriorityTier::from_priority(op.priority).dispatch_index()];
        if let Some(previous) = previous {
            counts[previous.index()] -= 1;
        }
        if let Some(block) = block {
            counts[block.index()] += 1;
        }
        self.revision = self.revision.wrapping_add(1);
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
