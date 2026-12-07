//! Shadow-time planning for a pinned headroom reservation.

use std::ops::Range;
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
struct Release {
    at: Tick,
    late: bool,
    resources: ActionResources,
    compute: bool,
    /// The head whose hold owns this attempt's lease, which it may revoke at any time.
    lease_holder: Option<OperationKey>,
}

/// Each worker's projected releases, computed at most once per [`Backfill`] and shared by every
/// head ranked against that worker, since a worker's releases do not depend on the head. The
/// scheduler owns it and every [`Backfill`] reuses it, so the steady state allocates nothing.
#[derive(Debug, Default)]
pub(crate) struct ReleaseSchedules {
    /// Every scheduled worker's releases, each worker's run sorted by time.
    releases: Vec<Release>,
    /// Indexed by worker slot: the run computed for that worker in the current pass.
    spans: Vec<Option<Span>>,
    /// Advances with every [`Backfill`], so runs of earlier passes never match.
    pass: u64,
}

#[derive(Debug, Clone)]
struct Span {
    worker: WorkerKey,
    pass: u64,
    releases: Range<usize>,
}

impl ReleaseSchedules {
    fn begin(&mut self) {
        self.pass = self.pass.wrapping_add(1);
        self.releases.clear();
    }

    fn span(&self, worker: WorkerKey) -> Option<Range<usize>> {
        let span = self.spans.get(slot(worker))?.as_ref()?;
        (span.worker == worker && span.pass == self.pass).then(|| span.releases.clone())
    }

    fn record(&mut self, worker: WorkerKey, releases: Range<usize>) {
        let slot = slot(worker);
        if self.spans.len() <= slot {
            self.spans.resize(slot + 1, None);
        }
        if let Some(span) = self.spans.get_mut(slot) {
            *span = Some(Span {
                worker,
                pass: self.pass,
                releases,
            });
        }
    }
}

fn slot(worker: WorkerKey) -> usize {
    usize::try_from(worker.index()).unwrap_or(usize::MAX)
}

pub(crate) struct Backfill<'a> {
    now: Now,
    budget: Duration,
    /// `[actions.headroom] overdue_horizon`.
    overdue_horizon: Duration,
    attempts: &'a Attempts,
    durations: &'a mut ActionDurations,
    schedules: &'a mut ReleaseSchedules,
}

impl<'a> Backfill<'a> {
    /// A projection at `now` over `attempts`, which stay fixed while it lives: it reuses each
    /// worker's releases across heads.
    pub(crate) fn new(
        now: Now,
        budget: Duration,
        overdue_horizon: Duration,
        attempts: &'a Attempts,
        durations: &'a mut ActionDurations,
        schedules: &'a mut ReleaseSchedules,
    ) -> Self {
        schedules.begin();
        Self {
            now,
            budget,
            overdue_horizon,
            attempts,
            durations,
            schedules,
        }
    }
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
        let shadow = queue.backfill_shadow(record.fleet, head).or_else(|| {
            self.projected_start(operations, head, worker, record)
                .and_then(ProjectedFit::shadow)
        });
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

    /// Projects when `head` fits `worker`, releasing the worker's attempts and leases in the
    /// order [`Self::schedule`] projects against the head's CPU, memory, disk and slot needs.
    /// `None` only when releasing everything still leaves no room.
    ///
    /// Its time ranks a hold's pin; its firm time is the shadow of the hold's speculative leases.
    pub(crate) fn projected_start(
        &mut self,
        operations: &Operations,
        head: QueueKey,
        worker_key: WorkerKey,
        worker: &Worker,
    ) -> Option<ProjectedFit> {
        let holder = head.key;
        let head = operations.get(holder)?;
        let capacity = worker.ledger.capacity();
        let schedule = self.schedule(operations, worker_key);
        let releases = self.schedules.releases.get(schedule).unwrap_or_default();
        // The head's own leases are its to revoke: they never stand in its way, so a shadow
        // projected again for a smaller head is never held back by fills leased for a larger one.
        let mut reserved = worker.ledger.reserved();
        let mut inflight = worker.inflight_attempts;
        for release in releases
            .iter()
            .filter(|release| release.lease_holder == Some(holder))
        {
            release.free(&mut reserved, &mut inflight);
        }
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
            return Some(ProjectedFit {
                at: self.now.tick,
                firm: Some(self.now.tick),
            });
        }
        // Every release projects the fit; late attempts never release in the firm projection.
        let mut every = (reserved, inflight);
        let mut firm = (reserved, inflight);
        let mut at = None;
        for release in releases
            .iter()
            .filter(|release| release.lease_holder != Some(holder))
        {
            if at.is_none() {
                release.free(&mut every.0, &mut every.1);
                if fits(every.0, every.1) {
                    at = Some(release.at);
                }
            }
            if release.late {
                continue;
            }
            release.free(&mut firm.0, &mut firm.1);
            if fits(firm.0, firm.1) {
                return Some(ProjectedFit {
                    at: at.unwrap_or(release.at),
                    firm: Some(release.at),
                });
            }
        }
        at.map(|at| ProjectedFit { at, firm: None })
    }

    /// `worker_key`'s releases in time order: attempts at their learned runtime, never after
    /// their attempt deadline (attempts without duration history at that deadline), and leases
    /// at their deadlines. Computed on first use in this pass.
    fn schedule(&mut self, operations: &Operations, worker_key: WorkerKey) -> Range<usize> {
        if let Some(schedule) = self.schedules.span(worker_key) {
            return schedule;
        }
        let start = self.schedules.releases.len();
        for &key in self.attempts.worker_attempts(worker_key) {
            let Some(attempt) = self.attempts.get(key) else {
                continue;
            };
            let lease_holder = attempt.backfill_lease().map(|lease| lease.holder);
            let (at, late) = if let Some(lease) = attempt.backfill_lease() {
                (lease.shadow.max(self.now.tick), false)
            } else if let Some(cleanup) = attempt.backfill_cleanup_deadline() {
                (cleanup.max(self.now.tick), false)
            } else {
                let Some(op) = operations.get(attempt.operation) else {
                    continue;
                };
                let started = attempt.accepted_at.unwrap_or(attempt.dispatched_at).tick;
                let runtime = self.durations.runtime(
                    target(op),
                    mnemonic(op),
                    self.now.tick.saturating_duration_since(started),
                    self.overdue_horizon,
                    self.now.wall,
                );
                // No attempt outlives its deadline: it is killed there. Without history the
                // deadline is the only bound, and like a guess it backs no shadow.
                let (end, late) = runtime.map_or((attempt.attempt_deadline, true), |runtime| {
                    (started + runtime.total, runtime.late)
                });
                (end.min(attempt.attempt_deadline).max(self.now.tick), late)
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
            self.schedules.releases.push(Release {
                at,
                late,
                resources,
                compute,
                lease_holder,
            });
        }
        let schedule = start..self.schedules.releases.len();
        if let Some(run) = self.schedules.releases.get_mut(schedule.clone()) {
            run.sort_unstable_by_key(|release| release.at);
        }
        self.schedules.record(worker_key, schedule.clone());
        schedule
    }
}

impl Release {
    fn free(&self, reserved: &mut ActionResources, inflight: &mut u32) {
        reserved.cpu_millicores = reserved
            .cpu_millicores
            .saturating_sub(self.resources.cpu_millicores);
        reserved.memory = reserved.memory.saturating_sub(self.resources.memory);
        reserved.disk = reserved.disk.saturating_sub(self.resources.disk);
        *inflight = inflight.saturating_sub(u32::from(self.compute));
    }
}

/// When a head is projected to fit a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProjectedFit {
    /// Projected fit time, never before now. It ranks pins.
    pub at: Tick,
    /// The fit when attempts that outlived their learned mean, or have no duration history, never
    /// release, so no guess backs it; `None` when the head needs such an attempt's resources.
    pub firm: Option<Tick>,
}

impl ProjectedFit {
    /// The backfill shadow this fit can fix.
    pub(crate) fn shadow(self) -> Option<Tick> {
        self.firm
    }
}

fn target(op: &Operation) -> &str {
    op.target.as_ref().map_or("", TargetLabel::as_str)
}

fn mnemonic(op: &Operation) -> &str {
    op.mnemonic.as_ref().map_or("", Mnemonic::as_str)
}
