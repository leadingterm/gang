//! Shadow-time planning for a pinned headroom reservation.

use std::time::Duration;

use gang_clock::Tick;
use gang_types::{ActionResources, Mnemonic, TargetLabel};

use crate::attempts::{AttemptPhase, Attempts};
use crate::durations::ActionDurations;
use crate::operations::{Now, Operation, OperationKey, Operations};
use crate::pending::Block;
use crate::queue::{OperationQueue, QueueKey};
use crate::workers::{Worker, WorkerKey, WorkerRegistry};

/// Whether an assignment can run without delaying a head, or has a revocable lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillKind {
    /// Work placed on an unheld worker while a head is protected.
    Extra,
    /// A revocable assignment on the held worker.
    Speculative {
        /// Fixed deadline after which the assignment must be preempted.
        shadow: Tick,
        /// Operation whose hold owns the lease.
        holder: OperationKey,
    },
}

/// Current owner and deadline of an unrevoked speculative assignment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackfillLease {
    /// Operation whose hold owns the lease.
    pub holder: OperationKey,
    /// Latest tick at which this lease can be revoked.
    pub shadow: Tick,
}

/// Why a speculative assignment was stopped before completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillStop {
    /// The assignment reached the hold's shadow deadline.
    Shadow,
    /// The worker did not acknowledge the assignment in time.
    AckTimeout,
}

impl BackfillStop {
    pub(crate) const ALL: [Self; 2] = [Self::Shadow, Self::AckTimeout];

    /// Stable metric label for this stop reason.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Shadow => "shadow",
            Self::AckTimeout => "ack_timeout",
        }
    }
}

#[derive(Debug)]
pub(crate) struct Release {
    at: Tick,
    resources: ActionResources,
    compute: bool,
}

pub(crate) struct Backfill<'a> {
    pub now: Now,
    pub budget: Duration,
    pub attempts: &'a Attempts,
    pub durations: &'a mut ActionDurations,
    pub releases: &'a mut Vec<Release>,
}

impl Backfill<'_> {
    pub(crate) fn try_place(
        &mut self,
        blocked: Block,
        op: &Operation,
        operations: &Operations,
        queue: &mut OperationQueue,
        workers: &WorkerRegistry,
    ) -> Result<(WorkerKey, Option<BackfillKind>), Block> {
        let Block::HeldBy { head, worker } = blocked else {
            return Err(blocked);
        };
        let Some(record) = workers.get(worker) else {
            return Err(blocked);
        };
        if queue
            .inherited_backfill_deadline(record.fleet, head)
            .is_some()
        {
            return Err(blocked);
        }
        if operations.get(head.key).is_none_or(|holder| {
            (record.has_inflight_slot() && record.ledger.fits(holder.reservation))
                || crate::placement::is_eligible(record, holder)
        }) {
            return Err(blocked);
        }
        if !queue.allows_backfill_credit(record.fleet, op.priority, head.tier()) {
            return Err(Block::NoTierCredit);
        }
        if op.backfill_preemptions >= queue.max_backfill_preemptions() {
            return Err(blocked);
        }
        let Some(tail) = self.durations.p99(
            target(op),
            mnemonic(op),
            self.now.wall,
            queue.min_backfill_samples(),
        ) else {
            return Err(blocked);
        };
        let earliest_finish = self.now.tick + tail;
        let shadow = queue
            .backfill_shadow(record.fleet, head)
            .or_else(|| self.projected_start(operations, head, worker, record));
        let Some(shadow) = shadow
            .filter(|&shadow| earliest_finish < shadow && shadow < self.now.tick + self.budget)
        else {
            return Err(blocked);
        };
        queue.record_backfill_shadow(record.fleet, head, shadow);
        Ok((
            worker,
            Some(BackfillKind::Speculative {
                shadow,
                holder: head.key,
            }),
        ))
    }

    /// Projects when `head` fits `worker` from learned attempt durations and outstanding lease
    /// deadlines, or `None` when an attempt the head waits for has no duration history.
    ///
    /// This is the shadow of a hold's speculative leases and the ranking of its pin.
    pub(crate) fn projected_start(
        &mut self,
        operations: &Operations,
        head: QueueKey,
        worker_key: WorkerKey,
        worker: &Worker,
    ) -> Option<Tick> {
        let head = operations.get(head.key)?;
        let mut reserved = worker.ledger.reserved();
        let capacity = worker.ledger.capacity();
        let mut inflight = worker.inflight_attempts;
        let fits = |reserved: ActionResources, inflight| {
            worker.slot_ceiling().is_none_or(|limit| inflight < limit)
                && head.reservation.cpu_millicores
                    <= capacity
                        .cpu_millicores
                        .saturating_sub(reserved.cpu_millicores)
                && head.reservation.memory <= capacity.memory.saturating_sub(reserved.memory)
                && head.reservation.disk <= capacity.disk.saturating_sub(reserved.disk)
        };
        if fits(reserved, inflight) {
            return Some(self.now.tick);
        }
        self.releases.clear();
        for &key in self.attempts.worker_attempts(worker_key) {
            let Some(attempt) = self.attempts.get(key) else {
                continue;
            };
            let at = if let Some(lease) = attempt.backfill_lease() {
                lease.shadow.max(self.now.tick)
            } else if let Some(cleanup) = attempt.backfill_cleanup_deadline() {
                cleanup.max(self.now.tick)
            } else {
                let Some(op) = operations.get(attempt.operation) else {
                    continue;
                };
                let Some(expected) =
                    self.durations
                        .expected(target(op), mnemonic(op), self.now.wall)
                else {
                    continue;
                };
                let at = attempt.accepted_at.unwrap_or(attempt.dispatched_at).tick + expected;
                if at <= self.now.tick {
                    continue;
                }
                at
            };
            let compute = attempt.phase != AttemptPhase::Executed;
            let resources = if compute {
                attempt.reservation
            } else {
                ActionResources {
                    disk: attempt.reservation.disk,
                    ..ActionResources::default()
                }
            };
            self.releases.push(Release {
                at,
                resources,
                compute,
            });
        }
        self.releases.sort_unstable_by_key(|release| release.at);
        for release in &*self.releases {
            reserved.cpu_millicores = reserved
                .cpu_millicores
                .saturating_sub(release.resources.cpu_millicores);
            reserved.memory = reserved.memory.saturating_sub(release.resources.memory);
            reserved.disk = reserved.disk.saturating_sub(release.resources.disk);
            inflight = inflight.saturating_sub(u32::from(release.compute));
            if fits(reserved, inflight) {
                return Some(release.at);
            }
        }
        None
    }
}

fn target(op: &Operation) -> &str {
    op.target.as_ref().map_or("", TargetLabel::as_str)
}

fn mnemonic(op: &Operation) -> &str {
    op.mnemonic.as_ref().map_or("", Mnemonic::as_str)
}
