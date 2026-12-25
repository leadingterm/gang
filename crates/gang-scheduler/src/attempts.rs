//! Attempt lifecycle state machine, worker-loss retry accounting, and ledger conservation
//! (`§5.5`).
//!
//! Invariants enforced across all transitions:
//! - Every admitted operation reaches a terminal stage (`Completed` or `Cancelled`) at most once.
//! - A worker's reserved CPU and memory equal the sum over its `Offered` and `Running` attempts;
//!   its reserved disk equals the sum over all non-`Completed` attempts (`Offered`, `Running`, and
//!   `Executed` awaiting `Completed`).

use std::collections::HashMap;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::time::Duration;

use gang_clock::{Tick, Timestamp};
use gang_config::ActionsConfig;
use gang_spi::{
    AttemptAttribution, AttemptOutcome, ExecutionTimes, KillReason, KillTermination, Phase,
};
use gang_types::{
    ActionEnvironment, ActionResources, AttemptId, Bytes, Digest, NonZeroBytes, OperationName,
    WorkerId,
};

use crate::admission::ActionProfile;
use crate::backfill::{BackfillKind, BackfillLease, BackfillStop};
use crate::capacity::CapacityCatalog;
use crate::durations::ActionDurations;
use crate::effects::CancelCause;
use crate::escalation::{
    EscalationDecision, EscalationFailure, EscalationInput, KillCause, KillResource, classify_kill,
    evaluate_escalation,
};
use crate::live::LiveIndex;
use crate::operations::{Now, OperationKey, OperationStage, Operations, Slab};
use crate::placement::PlacedAssignment;
use crate::qos::PriorityTier;
use crate::queue::OperationQueue;
use crate::rates::{SourceRates, execution_timing};
use crate::sketch::{Ending, LiveUsage, Observation, OperationPeaks, ResourceSketch, SketchKey};
use crate::workers::{WorkerKey, WorkerRegistry};

/// Generation-checked `u32` handle for an [`Attempt`] stored in [`Attempts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AttemptKey {
    index: u32,
    generation: u32,
}

impl AttemptKey {
    /// Returns the slab slot index.
    #[must_use]
    pub const fn index(self) -> u32 {
        self.index
    }

    /// Returns the slot generation counter.
    #[must_use]
    pub const fn generation(self) -> u32 {
        self.generation
    }
}

/// Lifecycle phase of a dispatched [`Attempt`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AttemptPhase {
    /// Dispatched to a worker via `Assign`, awaiting `Accept` or `Decline` before `ack_deadline`.
    Offered,
    /// Accepted by the worker and actively executing.
    Running,
    /// Execution finished on the worker; CPU and memory released, disk held until `Completed`.
    Executed,
}

/// Reason a worker declined an offered attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeclineReason {
    /// Worker lacked sufficient disk space; places worker in `disk_hold` until its next keepalive.
    DiskShortage,
    /// Worker is draining or shutting down.
    Draining,
    /// Worker is saturated by CPU pressure.
    CpuPressure,
}

impl DeclineReason {
    /// The reason as a log label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DiskShortage => "disk_shortage",
            Self::Draining => "draining",
            Self::CpuPressure => "cpu_pressure",
        }
    }
}

/// Directive to send `Kill` to a worker for a specific attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KillDirective {
    /// Target worker holding the attempt.
    pub worker: WorkerKey,
    /// Scheduler attempt key.
    pub attempt_key: AttemptKey,
    /// Wire `AttemptId` sent to the worker.
    pub attempt_id: AttemptId,
    /// Why the attempt is being killed.
    pub reason: KillReason,
}

pub(crate) enum BackfillRevocation {
    AlreadyStopping,
    Kill(KillDirective),
}

/// Terminal failure summary for an operation that will not be retried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalFailure {
    /// The action references CAS objects that must be uploaded again.
    MissingBlobs {
        /// Absent blobs.
        digests: Vec<Digest>,
        /// Original worker status, including precondition details.
        failure: Arc<WorkerFailure>,
    },
    /// Dispatch-stamped `attempt_deadline` passed without execution finishing.
    DeadlineExceeded {
        /// Operation name.
        operation: OperationName,
    },
    /// Resource kill could not escalate further.
    Escalation(EscalationFailure),
    /// An unretryable worker failure, or the last one after exhausting `max_job_retries`.
    Worker(Arc<WorkerFailure>),
    /// The rootfs the action is pinned to is served by no fleet any more: the last worker that
    /// reported it left while the fleets run another identity.
    RootfsRetired {
        /// Operation name.
        operation: OperationName,
        /// The pinned identity.
        environment: ActionEnvironment,
        /// The identities served now, sorted.
        offered: Vec<String>,
    },
    /// Worker disconnect / ack-timeout losses exhausted `max_worker_loss_retries`.
    WorkerLossExhausted {
        /// Operation name.
        operation: OperationName,
        /// Number of worker losses recorded.
        losses: u32,
    },
}

impl TerminalFailure {
    /// The failure as a log label.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::MissingBlobs { .. } => "missing_blobs",
            Self::DeadlineExceeded { .. } => "deadline_exceeded",
            Self::Escalation(_) => "escalation_exhausted",
            Self::Worker(failure) => match failure.code {
                WorkerFailureCode::Retryable(_) | WorkerFailureCode::DiskShortage => {
                    "retries_exhausted"
                }
                WorkerFailureCode::Permanent(_) => "worker_failure",
            },
            Self::WorkerLossExhausted { .. } => "worker_loss_exhausted",
            Self::RootfsRetired { .. } => "rootfs_retired",
        }
    }
}

/// State publication event emitted when an operation transitions stage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishEvent {
    /// Worker accepted the attempt and execution is in progress.
    Executing {
        /// Running operation key.
        operation: OperationKey,
        /// Active attempt identifier.
        attempt_id: AttemptId,
        /// Executing worker key.
        worker: WorkerKey,
    },
    /// Operation finished successfully.
    Completed {
        /// Completed operation key.
        operation: OperationKey,
    },
    /// Operation reached a terminal failure.
    Failed {
        /// Failed operation key.
        operation: OperationKey,
        /// Terminal failure cause.
        failure: TerminalFailure,
    },
    /// Operation was cancelled explicitly or by client-less timeout.
    Cancelled {
        /// Cancelled operation key.
        operation: OperationKey,
        /// Who cancelled it.
        cause: CancelCause,
    },
}

/// Resource and timing measurements reported by a worker in `Executed`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttemptUsage {
    /// Peak memory usage in bytes, if measured.
    pub peak_memory: Option<Bytes>,
    /// Peak private disk usage in bytes, if measured.
    pub peak_disk: Option<Bytes>,
    /// Cumulative CPU time consumed by the action's processes, or `None` when the worker did not
    /// measure it. An unmeasured attempt teaches nothing about CPU.
    pub cpu_time: Option<Duration>,
    /// Cumulative CPU pressure stall time (`cpu.pressure` `some` total), or `None` when the
    /// kernel did not expose PSI or the worker did not report it. Never fabricated as zero.
    pub cpu_pressure: Option<Duration>,
    /// Cumulative I/O pressure stall time (`io.pressure` `some` total), or `None` when the
    /// kernel did not expose PSI or the worker did not report it. Never fabricated as zero. A
    /// measurement: no scheduling decision reads it.
    pub io_pressure: Option<Duration>,
    /// True when co-residents denied this attempt its reserved CPU share for at least 15% of its
    /// sampled lifetime (saturated worker under CPU PSI stall). The scheduler keeps `cpu_time` for
    /// observability and still learns upward (`average >= assigned`), but skips learning a
    /// depressed average below the assigned reservation.
    pub cpu_starved: bool,
    /// Wall-clock execution duration on the worker.
    pub wall_time: Duration,
    /// Kernel `cgroup` `oom_kill` counter observed on the action's scope.
    pub oom_kills: u64,
}

/// Worker `Executed` event payload for [`Attempts::on_executed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutedReport<'a> {
    /// Wire `AttemptId` reported by the worker.
    pub attempt_id: &'a AttemptId,
    /// Current scheduler clock reading.
    pub now: Now,
    /// Measured CPU, memory, disk, and OOM counters.
    pub usage: AttemptUsage,
    /// How the worker reports the execution ended.
    pub termination: Termination,
    /// Side-channel `failure: memory` signal (applied only if no kill was already classified).
    pub side_channel_memory_failure: bool,
    /// Admission profile of the operation (`command_digest`, original `floors`).
    pub profile: &'a ActionProfile,
}

/// How a worker reports an attempt's execution ended. Only [`Termination::Exited`] measured the
/// action's true memory and disk peaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Termination {
    /// The process ended on its own, with any exit code.
    Exited,
    /// The worker stopped it for a client cancel or its own shutdown.
    Cancelled,
    /// The action timeout or the attempt deadline elapsed.
    DeadlineExceeded,
    /// The worker killed it for a resource.
    Killed(KillCause),
}

impl From<KillTermination> for Termination {
    fn from(termination: KillTermination) -> Self {
        match termination {
            KillTermination::Cancelled => Self::Cancelled,
            KillTermination::DeadlineExceeded => Self::DeadlineExceeded,
        }
    }
}

impl Termination {
    /// Returns the worker-classified resource kill, if any.
    #[must_use]
    pub const fn kill(self) -> Option<KillCause> {
        match self {
            Self::Killed(cause) => Some(cause),
            Self::Exited | Self::Cancelled | Self::DeadlineExceeded => None,
        }
    }
}

/// The status classes the scheduler distinguishes for failed worker completions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerFailureCode {
    /// A retryable status, including ambiguous failures from older workers.
    Retryable(i32),
    /// Local worker disk shortage; hold this worker until its next keepalive before reusing it.
    DiskShortage,
    /// A permanent failure whose wire code is retained for the client.
    Permanent(i32),
}

/// An opaque detail attached to a worker's error status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerFailureDetail {
    /// Type URL identifying the serialized detail.
    pub type_url: String,
    /// Serialized detail bytes.
    pub value: Vec<u8>,
}

/// Worker error status preserved independently of the RPC binding crate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerFailure {
    /// Worker error code.
    pub code: WorkerFailureCode,
    /// Worker diagnostic message.
    pub message: String,
    /// Opaque typed details in wire order.
    pub details: Vec<WorkerFailureDetail>,
}

/// Worker `Completed` status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompletionStatus {
    /// Action execution and output upload succeeded (`REAPI` status `OK`).
    Ok,
    /// The attempt could not grow its private scratch reservation.
    ScratchQuota(NonZeroBytes),
    /// Required CAS blobs are absent; retrying the worker cannot repair them.
    MissingBlobs {
        /// Absent blobs.
        digests: Vec<Digest>,
        /// Original worker status, including precondition details.
        failure: WorkerFailure,
    },
    /// Non-OK completion without any validated missing digests.
    Failed(WorkerFailure),
}

/// Worker `Completed` event payload for [`Attempts::on_completed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedReport<'a> {
    /// Wire `AttemptId` reported by the worker.
    pub attempt_id: &'a AttemptId,
    /// Current scheduler clock reading.
    pub now: Now,
    /// Execution completion status.
    pub status: CompletionStatus,
    /// Admission profile holding the original resource floors.
    pub profile: &'a ActionProfile,
    /// Worker-reported `(execution_started_at, execution_completed_at)` timestamps for duration and
    /// rate observation (`None` when timestamps were omitted or invalid).
    pub execution_timestamps: Option<(Timestamp, Timestamp)>,
}

/// A single dispatched execution attempt tracked by [`Attempts`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt {
    /// Unique `UUIDv4` attempt identifier sent to the worker.
    pub id: AttemptId,
    /// Operation being executed by this attempt.
    pub operation: OperationKey,
    /// Worker holding this attempt's reservations.
    pub worker: WorkerKey,
    /// Resource reservation held on `worker`'s ledger for this attempt, which grows with the
    /// working set it reports.
    pub reservation: ActionResources,
    /// The reservation this attempt was assigned at dispatch, which never changes: a kill
    /// teaches only past it.
    pub assigned: ActionResources,
    /// CPU priority tier at dispatch, unaffected by later operation promotion.
    pub tier: PriorityTier,
    cpu_reservation: AttemptCpuReservation,
    /// Current attempt phase.
    pub phase: AttemptPhase,
    /// Monotonic and wall-clock time when the attempt was dispatched.
    pub dispatched_at: Now,
    /// Queue entry this attempt was dispatched from, captured at dispatch so a later requeue of
    /// the operation does not move it.
    pub queued_at: Now,
    /// Monotonic deadline for receiving `Accept`/`Decline`.
    pub ack_deadline: Tick,
    /// Monotonic deadline for execution, replaced by the completion deadline at `Executed`.
    pub attempt_deadline: Tick,
    /// Wall-clock deadline for the current phase, used by controller handoff projections.
    pub deadline_wall: Timestamp,
    /// Timestamp when the worker acknowledged the attempt, if accepted.
    pub accepted_at: Option<Now>,
    /// `true` while this attempt still owns the operation's lifecycle outcome.
    owns_operation: bool,
    /// Whether the phase deadline already emitted its kill directive.
    deadline_expired: bool,
    backfill_lease: Option<BackfillLease>,
    backfill_cleanup_deadline: Option<Tick>,
    cpu_time: Option<Duration>,
    /// What the worker reported measuring when the attempt executed, if it did.
    reported: Option<AttemptUsage>,
    /// Peak count of other `Running` attempts on the same worker while this attempt ran;
    /// `None` until this attempt runs.
    peak_coresident: Option<u32>,
    /// What this attempt reported measuring while running, and the history key it bounds, from
    /// its first report until it leaves `Running`: at `Executed` or the loss of its worker, the
    /// ends every path observes.
    live: Option<LiveContribution>,
}

/// A running attempt's live measurement and the history key it bounds in [`LiveIndex`].
#[derive(Debug, Clone, PartialEq, Eq)]
struct LiveContribution {
    key: SketchKey,
    usage: LiveUsage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AttemptCpuReservation {
    guaranteed: bool,
    assign_seq: u64,
}

/// Live measurements for an active attempt: a working-set lower bound and a current CPU
/// estimate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptUsageUpdate {
    /// Attempt identifier.
    pub attempt_id: AttemptId,
    /// The attempt's current CPU estimate in millicores, which a later update may lower; zero
    /// when the update carries none.
    pub cpu_millicores: u64,
    /// Observed working-set memory.
    pub memory: Bytes,
}

impl Attempt {
    /// What the worker measured for this attempt, as it reported it in `Executed`.
    #[must_use]
    pub fn measurement(&self) -> Option<gang_spi::AttemptMeasurement> {
        self.reported.map(|usage| gang_spi::AttemptMeasurement {
            peak_memory: usage.peak_memory,
            peak_disk: usage.peak_disk,
            cpu_time: usage.cpu_time,
            cpu_pressure: usage.cpu_pressure,
            io_pressure: usage.io_pressure,
            wall_time: usage.wall_time,
            oom_kills: usage.oom_kills,
        })
    }

    /// Peak number of other attempts that ran concurrently on the same worker while this attempt
    /// ran, or `None` if this attempt never ran.
    #[must_use]
    pub const fn coresident_attempts(&self) -> Option<u32> {
        self.peak_coresident
    }

    /// Fills the queue and whole-attempt phases of `times` from this attempt's own queue entry.
    #[must_use]
    pub fn with_queue_phases(
        &self,
        mut times: ExecutionTimes,
        finished_at: Timestamp,
    ) -> ExecutionTimes {
        let queued_at = self.queued_at.wall;
        if queued_at <= self.dispatched_at.wall {
            times.queued = Phase::reported(queued_at, self.dispatched_at.wall);
            times.whole = Phase::reported(queued_at, finished_at);
        }
        times
    }

    /// Returns `true` while this attempt still owns the operation's lifecycle outcome.
    #[must_use]
    pub const fn owns_operation(&self) -> bool {
        self.owns_operation
    }

    fn owns_active_operation(&self, operations: &Operations) -> bool {
        self.owns_operation
            && operations
                .get(self.operation)
                .is_some_and(|op| op.stage == OperationStage::Running)
    }

    pub(crate) const fn backfill_preempted(&self) -> bool {
        self.backfill_cleanup_deadline.is_some()
    }

    /// Returns the lease of this attempt, if it is still speculative.
    #[must_use]
    pub const fn backfill_lease(&self) -> Option<BackfillLease> {
        self.backfill_lease
    }

    /// Deadline for releasing reservations after a speculative revocation.
    #[must_use]
    pub const fn backfill_cleanup_deadline(&self) -> Option<Tick> {
        self.backfill_cleanup_deadline
    }
}

/// Result of [`Attempts::on_accept`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcceptOutcome {
    /// Attempt transitioned from `Offered` to `Running`.
    Accepted {
        /// Key of the accepted attempt.
        attempt_key: AttemptKey,
        /// `Executing` event when the operation is still active and owned by this attempt.
        publish: Option<PublishEvent>,
    },
    /// Attempt was unknown or no longer in `Offered` phase.
    Ignored,
}

/// Result of [`Attempts::on_decline`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclineOutcome {
    /// Attempt declined and the operation was requeued at its original `seq` with no retry spent.
    Requeued {
        /// Attempt key removed.
        attempt_key: AttemptKey,
        /// Operation requeued for placement.
        operation: OperationKey,
        /// Declining worker.
        worker: WorkerKey,
        /// Decline reason.
        reason: DeclineReason,
        /// `true` when `disk_hold` was set on the worker (`DeclineReason::DiskShortage`).
        disk_hold_set: bool,
        /// Whether a speculative lease was revoked before the decline arrived.
        preempted: bool,
    },
    /// Attempt declined after the operation had already reached a terminal stage.
    DroppedTerminal {
        /// Attempt key removed.
        attempt_key: AttemptKey,
        /// Terminal operation key.
        operation: OperationKey,
        /// Declining worker.
        worker: WorkerKey,
        /// Decline reason.
        reason: DeclineReason,
        /// `true` when `disk_hold` was set on the worker.
        disk_hold_set: bool,
    },
    /// Attempt was unknown or no longer `Offered`.
    Ignored,
}

/// Result of [`Attempts::on_executed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutedOutcome {
    /// Compute (CPU and memory) released; disk remains reserved while awaiting `Completed`.
    AwaitingCompletion {
        /// Executed attempt key.
        attempt_key: AttemptKey,
        /// Operation key.
        operation: OperationKey,
        /// Worker holding disk until `Completed`.
        worker: WorkerKey,
    },
    /// Resource kill triggered escalation and requeued the operation; old attempt still holds disk
    /// on `worker` until `Completed`.
    EscalatedRequeue {
        /// Old attempt key awaiting `Completed` for disk release.
        attempt_key: AttemptKey,
        /// Requeued operation key.
        operation: OperationKey,
        /// Old worker key.
        worker: WorkerKey,
        /// Classified kill cause.
        cause: KillCause,
        /// Escalated reservation for the next attempt.
        next_reservation: ActionResources,
    },
    /// The operation terminated while the attempt retains disk until completion.
    Failed {
        /// Executed attempt key still awaiting `Completed` for disk release.
        attempt_key: AttemptKey,
        /// Operation key.
        operation: OperationKey,
        /// Worker holding disk until `Completed`.
        worker: WorkerKey,
        /// Terminal failure event to publish once.
        publish: PublishEvent,
    },
    /// Operation was already terminal (e.g. `DeadlineExceeded` or `Cancelled`); only worker CPU and
    /// memory were released.
    ReleasedComputeOnly {
        /// Attempt key.
        attempt_key: AttemptKey,
        /// Operation key.
        operation: OperationKey,
        /// Worker key.
        worker: WorkerKey,
    },
    /// Attempt was unknown or already `Executed`.
    Ignored,
}

/// Result of [`Attempts::on_completed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompletedOutcome {
    /// A preempted attempt was cleaned up without publishing its result.
    BackfillPreempted {
        /// Removed attempt key.
        attempt_key: AttemptKey,
        /// Operation key.
        operation: OperationKey,
        /// Worker whose reservation was released.
        worker: WorkerKey,
        /// CPU consumed before preemption, when reported.
        wasted_cpu: Option<Duration>,
        /// Whether the still-running operation was requeued.
        requeued: bool,
    },
    /// Attempt finished successfully, disk released, observations recorded, and terminal event
    /// emitted.
    Completed {
        /// Removed attempt key.
        attempt_key: AttemptKey,
        /// Completed operation key.
        operation: OperationKey,
        /// Worker whose disk was released.
        worker: WorkerKey,
        /// Terminal completion event.
        publish: PublishEvent,
    },
    /// Worker completion retried under `max_job_retries` at original `seq`.
    GenericRetry {
        /// Removed attempt key.
        attempt_key: AttemptKey,
        /// Requeued operation key.
        operation: OperationKey,
        /// Worker whose disk was released.
        worker: WorkerKey,
        /// Updated generic retry count.
        retries_used: u32,
    },
    /// The attempt requeued with increased scratch under the disk escalation budget.
    EscalatedRequeue {
        /// Removed attempt key.
        attempt_key: AttemptKey,
        /// Requeued operation key.
        operation: OperationKey,
    },
    /// A non-retryable completion or expired retry budget terminated the operation.
    Failed {
        /// Removed attempt key.
        attempt_key: AttemptKey,
        /// Failed operation key.
        operation: OperationKey,
        /// Worker whose disk was released.
        worker: WorkerKey,
        /// Terminal failure event.
        publish: PublishEvent,
    },
    /// Attempt belonged to an already-escalated or already-terminal operation; only disk was
    /// released.
    ReleasedDiskOnly {
        /// Removed attempt key.
        attempt_key: AttemptKey,
        /// Operation key.
        operation: OperationKey,
        /// Worker whose disk was released.
        worker: WorkerKey,
    },
    /// Attempt was unknown.
    Ignored,
}

/// Result of [`Attempts::on_ack_timeout`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AckTimeoutOutcome {
    /// Ack timed out while still `Offered`; attempt removed, reservation released, best-effort
    /// `Kill` emitted, and operation either requeued or terminated via worker-loss budget.
    TimedOut {
        /// Removed attempt key.
        attempt_key: AttemptKey,
        /// Operation key.
        operation: OperationKey,
        /// Unresponsive worker key.
        worker: WorkerKey,
        /// Best-effort kill directive for the worker.
        kill: KillDirective,
        /// `true` when the operation was requeued for retry.
        requeued: bool,
        /// Terminal failure event if worker-loss retries were exhausted.
        publish: Option<PublishEvent>,
    },
    /// Attempt already accepted, executed, or removed.
    Stale,
}

/// Result of [`Attempts::on_attempt_deadline`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptDeadlineOutcome {
    /// Execution or completion deadline expired. Execution reservations remain until `Executed`
    /// or worker loss; disk remains reserved until `Completed` or worker loss.
    Expired {
        /// Attempt key.
        attempt_key: AttemptKey,
        /// Operation key (possibly already terminal or owned by a newer attempt).
        operation: OperationKey,
        /// Worker running the expired attempt.
        worker: WorkerKey,
        /// Kill directive to send to the worker.
        kill: KillDirective,
        /// Terminal `DeadlineExceeded` event, only when the expired attempt owns the operation.
        publish: Option<PublishEvent>,
    },
    /// Attempt is unknown, already expired, or detached before execution finished.
    Stale,
}

/// Combined effects of [`Attempts::on_worker_lost`] when a worker disconnects or times out.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerLossOutcome {
    /// Attempts removed from the lost worker (for disarming timers).
    pub removed_attempts: Vec<AttemptKey>,
    /// Operations requeued at original `seq` with promoted priority/weight under
    /// `max_worker_loss_retries`.
    pub requeued: Vec<OperationKey>,
    pub(crate) preempted: Vec<OperationKey>,
    pub(crate) wasted_cpu: Duration,
    /// Terminal failure events for operations that exhausted `max_worker_loss_retries`.
    pub failed: Vec<PublishEvent>,
}

/// Result of [`Attempts::on_operation_cancelled`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelOutcome {
    /// Stage before cancellation (`None` if missing or already terminal).
    pub previous_stage: Option<OperationStage>,
    /// `Kill(Cancelled)` directive if an active `Offered` or `Running` attempt was running.
    pub kill: Option<KillDirective>,
    /// `PublishEvent::Cancelled` if cancellation transitioned a non-terminal operation.
    pub publish: Option<PublishEvent>,
}

/// Slab-indexed registry of active and post-execution attempts (`§5.5`).
#[derive(Debug, Clone, Default)]
pub struct Attempts {
    slab: Slab<Attempt>,
    by_id: HashMap<AttemptId, AttemptKey>,
    active_by_op: HashMap<OperationKey, AttemptKey>,
    by_worker: HashMap<WorkerKey, Vec<AttemptKey>>,
    completed_count: u64,
    cpu_starved_samples: u64,
    live: LiveIndex,
}

impl Attempts {
    /// Drains how many naturally exited attempts skipped CPU learning because they were starved
    /// below their assigned CPU reservation since the last collection.
    pub fn take_cpu_starved_samples(&mut self) -> u64 {
        std::mem::take(&mut self.cpu_starved_samples)
    }
    pub(crate) fn attribution(
        &self,
        key: AttemptKey,
        worker: &WorkerId,
        finished_at: Timestamp,
        outcome: AttemptOutcome,
    ) -> Option<(OperationKey, AttemptAttribution)> {
        let attempt = self.get(key)?;
        Some((
            attempt.operation,
            AttemptAttribution {
                id: attempt.id.clone(),
                worker: worker.clone(),
                dispatched_at: attempt.dispatched_at.wall,
                accepted_at: attempt.accepted_at.map(|accepted| accepted.wall),
                finished_at,
                times: attempt.with_queue_phases(ExecutionTimes::default(), finished_at),
                outcome,
                input_fetch: None,
                assigned: attempt.assigned,
                measured: attempt.measurement(),
                coresident_attempts: attempt.coresident_attempts(),
            },
        ))
    }

    pub(crate) fn lost_attributions<'a>(
        &'a self,
        worker: WorkerKey,
        id: &'a WorkerId,
        finished_at: Timestamp,
    ) -> impl Iterator<Item = (OperationKey, AttemptAttribution)> + 'a {
        self.worker_attempts(worker).iter().filter_map(move |&key| {
            if !self.get(key)?.owns_operation() {
                return None;
            }
            self.attribution(key, id, finished_at, AttemptOutcome::WorkerLost)
        })
    }

    /// Grows the ledger reservation of one of `worker_key`'s unfinished attempts to its working
    /// set and, once it runs, records the live measurement against `history`, returning the key
    /// whose live bound the update changed.
    ///
    /// The working set is a lower bound and only grows. The CPU estimate replaces the last one,
    /// up or down; an update without one keeps it. An attempt bounds the `history` of its first
    /// report until it ends. `O(log n)` for the key's `n` running attempts.
    pub(crate) fn ratchet_inflight(
        &mut self,
        worker_key: WorkerKey,
        update: &AttemptUsageUpdate,
        workers: &mut WorkerRegistry,
        history: Option<&SketchKey>,
    ) -> Option<SketchKey> {
        let key = self.lookup_id(&update.attempt_id)?;
        let attempt = self.slab.get_mut(key.index, key.generation)?;
        if attempt.worker != worker_key || attempt.phase == AttemptPhase::Executed {
            return None;
        }
        let worker = workers.get_mut(worker_key)?;
        let memory = update
            .memory
            .min(worker.ceilings.memory)
            .max(attempt.reservation.memory);
        let memory_delta = memory.saturating_sub(attempt.reservation.memory);
        if memory_delta.get() > 0 {
            worker.ledger.ratchet_compute(0, memory_delta).ok()?;
            attempt.reservation.memory = memory;
        }
        if attempt.phase != AttemptPhase::Running {
            return None;
        }
        if attempt.live.is_none() {
            attempt.live = Some(LiveContribution {
                key: history?.clone(),
                usage: LiveUsage::default(),
            });
        }
        let live = attempt.live.as_mut()?;
        let old = live.usage;
        if update.cpu_millicores > 0 {
            live.usage.cpu_millicores = update.cpu_millicores;
        }
        live.usage.memory_kb = old.memory_kb.max(update.memory.get().div_ceil(1024));
        let before = self.live.usage(&live.key);
        self.live.replace(&live.key, key, old, live.usage);
        (self.live.usage(&live.key) != before).then(|| live.key.clone())
    }

    /// The live usage bounding history `key`: the largest of each dimension over its running
    /// attempts' reports. `O(log n)` for the key's `n` running attempts.
    #[must_use]
    pub(crate) fn live_usage(&self, key: &SketchKey) -> LiveUsage {
        self.live.usage(key)
    }

    /// The history key `attempt` bounds while it runs, once it reported.
    #[must_use]
    pub(crate) fn live_key(&self, attempt: AttemptKey) -> Option<&SketchKey> {
        Some(&self.get(attempt)?.live.as_ref()?.key)
    }

    /// Creates an empty attempt registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of tracked non-`Completed` attempts.
    #[must_use]
    pub fn len(&self) -> usize {
        self.slab.len()
    }

    /// Returns `true` when no non-`Completed` attempts exist.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slab.is_empty()
    }

    /// Monotonic count of operations that finished with [`CompletionStatus::Ok`] on a worker.
    #[must_use]
    pub const fn completed_count(&self) -> u64 {
        self.completed_count
    }

    /// Borrows an attempt by its generation-checked [`AttemptKey`].
    #[must_use]
    pub fn get(&self, key: AttemptKey) -> Option<&Attempt> {
        self.slab.get(key.index, key.generation)
    }

    /// Resolves a wire [`AttemptId`] to its [`AttemptKey`].
    #[must_use]
    pub fn lookup_id(&self, id: &AttemptId) -> Option<AttemptKey> {
        self.by_id.get(id).copied()
    }

    /// The assignment sequence `attempt` was dispatched with on `worker`, which names it in the
    /// worker's CPU accounting; `None` for an unknown attempt or one of another worker.
    #[must_use]
    pub(crate) fn assign_seq_on(&self, id: &AttemptId, worker: WorkerKey) -> Option<u64> {
        let attempt = self.get(self.lookup_id(id)?)?;
        (attempt.worker == worker).then_some(attempt.cpu_reservation.assign_seq)
    }

    /// Returns the active (`Offered` or `Running`) attempt for `op`, if any.
    #[must_use]
    pub fn active_for_operation(&self, op: OperationKey) -> Option<AttemptKey> {
        self.active_by_op.get(&op).copied()
    }

    /// Iterates over all tracked non-`Completed` attempts (`Offered`, `Running`, and `Executed`).
    pub fn iter(&self) -> impl Iterator<Item = (AttemptKey, &Attempt)> {
        self.slab
            .iter()
            .map(|(index, generation, attempt)| (AttemptKey { index, generation }, attempt))
    }

    /// Iterates over `(OperationKey, AttemptKey)` pairs for operations with an active attempt.
    pub fn active_operations(&self) -> impl Iterator<Item = (OperationKey, AttemptKey)> + '_ {
        self.active_by_op
            .iter()
            .map(|(&op, &attempt)| (op, attempt))
    }

    /// Returns all non-`Completed` attempts (`Offered`, `Running`, `Executed`) owned by `worker`.
    #[must_use]
    pub fn worker_attempts(&self, worker: WorkerKey) -> &[AttemptKey] {
        self.by_worker.get(&worker).map_or(&[], Vec::as_slice)
    }

    /// Returns the latest current-phase wall-clock deadline among all non-`Completed` attempts
    /// owned by `worker` (for `ControllerHandOff::refresh_drain`).
    #[must_use]
    pub fn latest_attempt_deadline(&self, worker: WorkerKey) -> Option<Timestamp> {
        self.worker_attempts(worker)
            .iter()
            .filter_map(|&key| self.get(key))
            .map(|attempt| attempt.deadline_wall)
            .max()
    }

    /// Records a newly placed assignment as an [`AttemptPhase::Offered`] attempt with
    /// dispatch-stamped `ack_deadline` and `attempt_deadline`.
    pub fn dispatch(
        &mut self,
        assignment: PlacedAssignment,
        attempt_id: AttemptId,
        now: Now,
        ack_timeout: Duration,
        attempt_budget: Duration,
    ) -> Option<AttemptKey> {
        if self.by_id.contains_key(&attempt_id) {
            return None;
        }
        let attempt = Attempt {
            id: attempt_id.clone(),
            operation: assignment.operation,
            worker: assignment.worker,
            reservation: assignment.reservation,
            assigned: assignment.reservation,
            tier: PriorityTier::from_priority(assignment.priority),
            cpu_reservation: AttemptCpuReservation {
                guaranteed: assignment.guaranteed,
                assign_seq: assignment.assign_seq,
            },
            phase: AttemptPhase::Offered,
            dispatched_at: now,
            queued_at: assignment.queued_at,
            ack_deadline: now.tick + ack_timeout,
            attempt_deadline: now.tick + attempt_budget,
            deadline_wall: now.wall + attempt_budget,
            accepted_at: None,
            owns_operation: true,
            deadline_expired: false,
            backfill_lease: match assignment.backfill {
                Some(BackfillKind::Speculative { holder, shadow }) => {
                    Some(BackfillLease { holder, shadow })
                }
                _ => None,
            },
            backfill_cleanup_deadline: None,
            cpu_time: None,
            reported: None,
            peak_coresident: None,
            live: None,
        };
        let (index, generation) = self.slab.insert(attempt)?;
        let key = AttemptKey { index, generation };
        self.by_id.insert(attempt_id, key);
        self.active_by_op.insert(assignment.operation, key);
        self.by_worker
            .entry(assignment.worker)
            .or_default()
            .push(key);
        Some(key)
    }

    /// Handles worker `Accept` for an `Offered` attempt before `ack_deadline`.
    pub fn on_accept(
        &mut self,
        attempt_id: &AttemptId,
        now: Now,
        operations: &Operations,
    ) -> AcceptOutcome {
        let Some(key) = self.lookup_id(attempt_id) else {
            return AcceptOutcome::Ignored;
        };
        let Some(attempt) = self.slab.get_mut(key.index, key.generation) else {
            return AcceptOutcome::Ignored;
        };
        if attempt.phase != AttemptPhase::Offered {
            return AcceptOutcome::Ignored;
        }
        attempt.phase = AttemptPhase::Running;
        attempt.accepted_at = Some(now);
        let worker = attempt.worker;

        let publish = if attempt.owns_operation
            && !attempt.backfill_preempted()
            && operations
                .get(attempt.operation)
                .is_some_and(|op| op.stage == OperationStage::Running)
        {
            Some(PublishEvent::Executing {
                operation: attempt.operation,
                attempt_id: attempt.id.clone(),
                worker,
            })
        } else {
            None
        };
        self.record_coresidency(worker);

        AcceptOutcome::Accepted {
            attempt_key: key,
            publish,
        }
    }

    /// Updates `peak_coresident` for every `Running` attempt on `worker` from the count of
    /// other `Running` attempts currently sharing `worker`.
    fn record_coresidency(&mut self, worker: WorkerKey) {
        let Some(keys) = self.by_worker.get(&worker) else {
            return;
        };
        let running = keys
            .iter()
            .filter(|&&key| {
                self.slab
                    .get(key.index, key.generation)
                    .is_some_and(|attempt| attempt.phase == AttemptPhase::Running)
            })
            .count();
        let others = u32::try_from(running.saturating_sub(1)).unwrap_or(u32::MAX);
        for &key in keys {
            if let Some(attempt) = self.slab.get_mut(key.index, key.generation)
                && attempt.phase == AttemptPhase::Running
            {
                attempt.peak_coresident = Some(
                    attempt
                        .peak_coresident
                        .map_or(others, |prev| prev.max(others)),
                );
            }
        }
    }

    /// Handles worker `Decline` (`DiskShortage` or `Draining`) for an `Offered` attempt.
    ///
    /// Releases all reservations on the worker, applies `disk_hold` on `DiskShortage`, and requeues
    /// the operation at its original `seq` without consuming any retry budget.
    pub fn on_decline(
        &mut self,
        attempt_id: &AttemptId,
        reason: DeclineReason,
        now: Now,
        operations: &mut Operations,
        queue: &mut OperationQueue,
        workers: &mut WorkerRegistry,
    ) -> DeclineOutcome {
        let Some(key) = self.lookup_id(attempt_id) else {
            return DeclineOutcome::Ignored;
        };
        let Some(phase) = self.get(key).map(|a| a.phase) else {
            return DeclineOutcome::Ignored;
        };
        if phase != AttemptPhase::Offered {
            return DeclineOutcome::Ignored;
        }
        let Some(attempt) = self.remove_attempt(key) else {
            return DeclineOutcome::Ignored;
        };

        let _ = workers.on_attempt_aborted(
            attempt.worker,
            attempt.reservation,
            attempt.tier,
            attempt.cpu_reservation.guaranteed,
            attempt.cpu_reservation.assign_seq,
        );
        if reason == DeclineReason::CpuPressure
            && let Some(worker) = workers.get_mut(attempt.worker)
        {
            worker.hold_cpu(attempt.tier);
        }
        let disk_hold_set = if reason == DeclineReason::DiskShortage {
            workers.set_disk_hold(attempt.worker)
        } else {
            false
        };

        let requeued = attempt.owns_operation && operations.requeue(attempt.operation, now, queue);
        if requeued {
            DeclineOutcome::Requeued {
                attempt_key: key,
                operation: attempt.operation,
                worker: attempt.worker,
                reason,
                disk_hold_set,
                preempted: attempt.backfill_preempted(),
            }
        } else {
            DeclineOutcome::DroppedTerminal {
                attempt_key: key,
                operation: attempt.operation,
                worker: attempt.worker,
                reason,
                disk_hold_set,
            }
        }
    }

    /// Handles worker `Executed` report: releases CPU and memory while retaining disk until
    /// `Completed`, records a sketch sample, and evaluates kill classification / escalation (`§5.7`).
    #[allow(
        clippy::too_many_arguments,
        reason = "pure state transition requires explicit domain registries and policy"
    )]
    pub fn on_executed(
        &mut self,
        report: &ExecutedReport<'_>,
        actions: &ActionsConfig,
        capacity: &CapacityCatalog,
        sketch: &mut ResourceSketch,
        operations: &mut Operations,
        queue: &mut OperationQueue,
        workers: &mut WorkerRegistry,
    ) -> ExecutedOutcome {
        let Some(key) = self.lookup_id(report.attempt_id) else {
            return ExecutedOutcome::Ignored;
        };
        let Some((preempted, assigned)) = self
            .get(key)
            .map(|attempt| (attempt.backfill_preempted(), attempt.assigned))
        else {
            return ExecutedOutcome::Ignored;
        };
        let Some((worker, operation, reservation, tier, guaranteed, assign_seq, owns_operation)) =
            self.mark_phase_executed(key, report.usage)
        else {
            return ExecutedOutcome::Ignored;
        };

        let _ = workers.on_attempt_executed(worker, reservation, tier, guaranteed, assign_seq);

        let snapshot = if !preempted && owns_operation {
            operation_exec_snapshot(operations, operation, report.profile.history.key())
        } else {
            None
        };
        let Some((sketch_key, action_name, retry_counts, peaks)) = snapshot else {
            if !preempted {
                self.detach_operation(key, operation);
            }
            return ExecutedOutcome::ReleasedComputeOnly {
                attempt_key: key,
                operation,
                worker,
            };
        };

        let (kill, starved_dropped) =
            observe_execution(sketch, sketch_key, report, assigned, peaks);
        if starved_dropped {
            self.cpu_starved_samples = self.cpu_starved_samples.saturating_add(1);
        }

        if report.termination == Termination::DeadlineExceeded {
            self.detach_operation(key, operation);
            return finish_worker_deadline(key, operation, worker, operations, queue);
        }

        let Some(cause) = kill else {
            return ExecutedOutcome::AwaitingCompletion {
                attempt_key: key,
                operation,
                worker,
            };
        };

        self.detach_operation(key, operation);
        let measured_peak_kb = match cause.resource() {
            KillResource::Memory => usage_kib(report.usage.peak_memory),
            KillResource::Disk => usage_kib(report.usage.peak_disk),
        };
        let Some(pin) = operations.get(operation).map(|op| &op.environment) else {
            return ExecutedOutcome::ReleasedComputeOnly {
                attempt_key: key,
                operation,
                worker,
            };
        };
        let input = EscalationInput {
            action: &action_name,
            cause,
            measured_peak_kb,
            current_reservation: reservation,
            cpu_before_memory_fit: report.profile.cpu_before_memory_fit,
            floors: report.profile.floors,
            candidates: report.profile.admitted(capacity.current(), pin, workers),
            retry_counts,
        };
        let escalation = apply_escalation(
            operation,
            evaluate_escalation(&input, actions, capacity),
            report.now,
            operations,
            queue,
        );
        executed_escalation_outcome(key, operation, worker, cause, escalation)
    }

    fn mark_phase_executed(
        &mut self,
        key: AttemptKey,
        usage: AttemptUsage,
    ) -> Option<(
        WorkerKey,
        OperationKey,
        ActionResources,
        PriorityTier,
        bool,
        u64,
        bool,
    )> {
        let (was_offered, worker) = {
            let attempt = self.slab.get(key.index, key.generation)?;
            if attempt.phase == AttemptPhase::Executed {
                return None;
            }
            (attempt.phase == AttemptPhase::Offered, attempt.worker)
        };
        if was_offered {
            if let Some(attempt) = self.slab.get_mut(key.index, key.generation) {
                attempt.phase = AttemptPhase::Running;
            }
            self.record_coresidency(worker);
        }
        let attempt = self.slab.get_mut(key.index, key.generation)?;
        end_live(&mut self.live, key, attempt);
        attempt.phase = AttemptPhase::Executed;
        attempt.cpu_time = usage.cpu_time;
        attempt.reported = Some(usage);
        Some((
            attempt.worker,
            attempt.operation,
            attempt.reservation,
            attempt.tier,
            attempt.cpu_reservation.guaranteed,
            attempt.cpu_reservation.assign_seq,
            attempt.owns_operation,
        ))
    }

    fn detach_operation(&mut self, key: AttemptKey, operation: OperationKey) {
        if let Some(attempt) = self.slab.get_mut(key.index, key.generation) {
            attempt.owns_operation = false;
        }
        if self.active_by_op.get(&operation) == Some(&key) {
            self.active_by_op.remove(&operation);
        }
    }

    /// Handles worker `Completed` report: releases disk on the worker ledger, updates completion
    /// counter, duration/rate estimators, and applies retry or escalation policy to failures.
    #[allow(
        clippy::too_many_arguments,
        reason = "pure completion requires explicit domain registries and estimators"
    )]
    pub fn on_completed(
        &mut self,
        report: CompletedReport<'_>,
        actions: &ActionsConfig,
        capacity: &CapacityCatalog,
        operations: &mut Operations,
        queue: &mut OperationQueue,
        workers: &mut WorkerRegistry,
        durations: &mut ActionDurations,
        rates: &mut SourceRates,
    ) -> CompletedOutcome {
        let Some(key) = self.lookup_id(report.attempt_id) else {
            return CompletedOutcome::Ignored;
        };
        let Some(attempt) = self.remove_attempt(key) else {
            return CompletedOutcome::Ignored;
        };

        release_completed_reservation(&attempt, workers);

        let is_active_op = attempt.owns_active_operation(operations);
        if attempt.backfill_preempted()
            && !(is_active_op && matches!(report.status, CompletionStatus::Ok))
        {
            let requeued = is_active_op && operations.requeue(attempt.operation, report.now, queue);
            return CompletedOutcome::BackfillPreempted {
                attempt_key: key,
                operation: attempt.operation,
                worker: attempt.worker,
                wasted_cpu: attempt.cpu_time,
                requeued,
            };
        }
        if !is_active_op {
            return CompletedOutcome::ReleasedDiskOnly {
                attempt_key: key,
                operation: attempt.operation,
                worker: attempt.worker,
            };
        }

        match report.status {
            CompletionStatus::MissingBlobs { digests, failure } => finish_completion_failure(
                key,
                &attempt,
                TerminalFailure::MissingBlobs {
                    digests,
                    failure: Arc::new(failure),
                },
                operations,
                queue,
            ),
            CompletionStatus::Ok => {
                self.completed_count = self.completed_count.saturating_add(1);
                record_successful_completion(
                    &attempt,
                    report.now,
                    report.execution_timestamps,
                    operations,
                    durations,
                    rates,
                );
                complete_if_running(operations, attempt.operation, queue);
                CompletedOutcome::Completed {
                    attempt_key: key,
                    operation: attempt.operation,
                    worker: attempt.worker,
                    publish: PublishEvent::Completed {
                        operation: attempt.operation,
                    },
                }
            }
            CompletionStatus::ScratchQuota(required) => scratch_completion(
                key,
                &attempt,
                required,
                report.profile,
                (actions, capacity, workers, report.now),
                operations,
                queue,
            ),
            CompletionStatus::Failed(failure) => {
                if failure.code == WorkerFailureCode::DiskShortage {
                    let _ = workers.set_disk_hold(attempt.worker);
                }
                handle_worker_failure(
                    key,
                    &attempt,
                    failure,
                    (actions, report.now),
                    operations,
                    queue,
                )
            }
        }
    }

    /// Expires an unacknowledged `Offered` attempt on `ack_deadline`, emitting a best-effort
    /// `Kill` and applying the `max_worker_loss_retries` budget (`§5.5`).
    pub fn on_ack_timeout(
        &mut self,
        attempt_key: AttemptKey,
        max_worker_loss_retries: NonZeroU32,
        now: Now,
        operations: &mut Operations,
        queue: &mut OperationQueue,
        workers: &mut WorkerRegistry,
    ) -> AckTimeoutOutcome {
        let Some(phase) = self
            .get(attempt_key)
            .filter(|a| !a.backfill_preempted())
            .map(|a| a.phase)
        else {
            return AckTimeoutOutcome::Stale;
        };
        if phase != AttemptPhase::Offered {
            return AckTimeoutOutcome::Stale;
        }
        let Some(attempt) = self.remove_attempt(attempt_key) else {
            return AckTimeoutOutcome::Stale;
        };

        let _ = workers.on_attempt_aborted(
            attempt.worker,
            attempt.reservation,
            attempt.tier,
            attempt.cpu_reservation.guaranteed,
            attempt.cpu_reservation.assign_seq,
        );
        let kill = KillDirective {
            worker: attempt.worker,
            attempt_key,
            attempt_id: attempt.id,
            reason: KillReason::AckTimeout,
        };

        let (requeued, publish) = if attempt.owns_operation {
            apply_worker_loss(
                attempt.operation,
                max_worker_loss_retries,
                now,
                operations,
                queue,
            )
        } else {
            (false, None)
        };

        AckTimeoutOutcome::TimedOut {
            attempt_key,
            operation: attempt.operation,
            worker: attempt.worker,
            kill,
            requeued,
            publish,
        }
    }

    /// Bounds the remaining attempt budget by a post-`Executed` completion timeout.
    /// Duplicate `Executed` messages must not call this method or extend the deadline.
    pub(crate) fn start_completion_timeout(
        &mut self,
        key: AttemptKey,
        now: Now,
        timeout: Duration,
    ) -> Option<Tick> {
        let attempt = self.slab.get_mut(key.index, key.generation)?;
        if attempt.phase != AttemptPhase::Executed || attempt.deadline_expired {
            return None;
        }
        let completion_deadline = now.tick + timeout;
        if completion_deadline < attempt.attempt_deadline {
            attempt.attempt_deadline = completion_deadline;
            attempt.deadline_wall = now.wall + timeout;
        }
        Some(attempt.attempt_deadline)
    }

    /// Expires the current phase deadline and emits `Kill(DeadlineExceeded)`. An owning attempt
    /// terminates its operation without retry. Reservations remain held until worker cleanup
    /// or loss, including detached uploads whose operation was cancelled or escalated (`§5.5`).
    pub fn on_attempt_deadline(
        &mut self,
        attempt_key: AttemptKey,
        operations: &mut Operations,
        queue: &mut OperationQueue,
        _workers: &mut WorkerRegistry,
    ) -> AttemptDeadlineOutcome {
        let (worker, operation, attempt_id, owns_operation) = {
            let Some(attempt) = self.slab.get_mut(attempt_key.index, attempt_key.generation) else {
                return AttemptDeadlineOutcome::Stale;
            };
            if attempt.backfill_preempted()
                || attempt.deadline_expired
                || (!attempt.owns_operation && attempt.phase != AttemptPhase::Executed)
            {
                return AttemptDeadlineOutcome::Stale;
            }
            let owns_operation = attempt.owns_operation;
            attempt.owns_operation = false;
            attempt.deadline_expired = true;
            (
                attempt.worker,
                attempt.operation,
                attempt.id.clone(),
                owns_operation,
            )
        };
        if self.active_by_op.get(&operation) == Some(&attempt_key) {
            self.active_by_op.remove(&operation);
        }
        let publish = if owns_operation {
            operations
                .get(operation)
                .map(|op| op.name.clone())
                .and_then(|name| {
                    operations
                        .complete(operation, queue)
                        .ok()
                        .map(|()| PublishEvent::Failed {
                            operation,
                            failure: TerminalFailure::DeadlineExceeded { operation: name },
                        })
                })
        } else {
            None
        };

        AttemptDeadlineOutcome::Expired {
            attempt_key,
            operation,
            worker,
            kill: KillDirective {
                worker,
                attempt_key,
                attempt_id,
                reason: KillReason::DeadlineExceeded,
            },
            publish,
        }
    }

    /// Handles worker disconnect or `worker_timeout`: removes every attempt owned by `worker` and
    /// requeues active operations at their original `seq` (preserving promoted priority/weight)
    /// within `max_worker_loss_retries` (`§5.5`).
    pub fn on_worker_lost(
        &mut self,
        worker: WorkerKey,
        max_worker_loss_retries: NonZeroU32,
        now: Now,
        operations: &mut Operations,
        queue: &mut OperationQueue,
    ) -> WorkerLossOutcome {
        self.remove_worker_attempts(
            worker,
            Some(max_worker_loss_retries),
            now,
            operations,
            queue,
        )
    }

    pub(crate) fn on_worker_fenced(
        &mut self,
        worker: WorkerKey,
        now: Now,
        operations: &mut Operations,
        queue: &mut OperationQueue,
    ) -> WorkerLossOutcome {
        self.remove_worker_attempts(worker, None, now, operations, queue)
    }

    fn remove_worker_attempts(
        &mut self,
        worker: WorkerKey,
        max_worker_loss_retries: Option<NonZeroU32>,
        now: Now,
        operations: &mut Operations,
        queue: &mut OperationQueue,
    ) -> WorkerLossOutcome {
        let mut outcome = WorkerLossOutcome::default();
        let Some(keys) = self.by_worker.remove(&worker) else {
            return outcome;
        };
        for key in keys {
            let Some(mut attempt) = self.slab.remove(key.index, key.generation) else {
                continue;
            };
            end_live(&mut self.live, key, &mut attempt);
            self.by_id.remove(&attempt.id);
            if self.active_by_op.get(&attempt.operation) == Some(&key) {
                self.active_by_op.remove(&attempt.operation);
            }
            outcome.removed_attempts.push(key);
            if attempt.backfill_preempted() {
                outcome.wasted_cpu = outcome
                    .wasted_cpu
                    .saturating_add(attempt.cpu_time.unwrap_or_default());
                if attempt.owns_operation && operations.requeue(attempt.operation, now, queue) {
                    outcome.preempted.push(attempt.operation);
                }
                continue;
            }
            if !attempt.owns_operation {
                continue;
            }
            let (requeued, failed) = if let Some(max_retries) = max_worker_loss_retries {
                apply_worker_loss(attempt.operation, max_retries, now, operations, queue)
            } else {
                (operations.requeue(attempt.operation, now, queue), None)
            };
            if requeued {
                outcome.requeued.push(attempt.operation);
            }
            if let Some(event) = failed {
                outcome.failed.push(event);
            }
        }
        outcome
    }

    pub(crate) fn preempt_backfill(
        &mut self,
        attempt_key: AttemptKey,
        cleanup_deadline: Tick,
        reason: BackfillStop,
        operations: &mut Operations,
    ) -> Option<BackfillRevocation> {
        let attempt = self
            .slab
            .get_mut(attempt_key.index, attempt_key.generation)?;
        if attempt.backfill_preempted() {
            return None;
        }
        attempt.backfill_lease = None;
        attempt.backfill_cleanup_deadline = Some(cleanup_deadline);
        if reason == BackfillStop::Shadow
            && attempt.owns_operation
            && let Some(op) = operations.get_mut(attempt.operation)
            && op.stage == OperationStage::Running
        {
            op.backfill_preemptions = op.backfill_preemptions.saturating_add(1);
        }
        if attempt.deadline_expired || !attempt.owns_operation {
            return Some(BackfillRevocation::AlreadyStopping);
        }
        Some(BackfillRevocation::Kill(KillDirective {
            worker: attempt.worker,
            attempt_key,
            attempt_id: attempt.id.clone(),
            reason: match reason {
                BackfillStop::Shadow => KillReason::Cancelled,
                BackfillStop::AckTimeout => KillReason::AckTimeout,
            },
        }))
    }

    pub(crate) fn set_backfill_lease(&mut self, key: AttemptKey, lease: Option<BackfillLease>) {
        if let Some(attempt) = self.slab.get_mut(key.index, key.generation) {
            attempt.backfill_lease = lease;
        }
    }

    /// Cancels `op_key` immediately (`CancelOperation`): dequeues if queued, or marks `Cancelled`
    /// and emits `Kill(Cancelled)` if running while retaining worker reservations until `Executed`
    /// or worker loss (`§5.5`).
    pub fn on_operation_cancelled(
        &mut self,
        op_key: OperationKey,
        operations: &mut Operations,
        queue: &mut OperationQueue,
    ) -> CancelOutcome {
        let previous_stage = operations.cancel(op_key, queue);
        let Some(prev) = previous_stage else {
            return CancelOutcome {
                previous_stage: None,
                kill: None,
                publish: None,
            };
        };

        let kill = if prev == OperationStage::Running {
            self.mark_cancelled_kill(op_key)
        } else {
            None
        };

        CancelOutcome {
            previous_stage: Some(prev),
            kill,
            publish: Some(PublishEvent::Cancelled {
                operation: op_key,
                cause: CancelCause::Client,
            }),
        }
    }

    /// Detaches ownership from the active attempt for `op_key` (if any) and builds a
    /// `Kill(Cancelled)` directive without modifying `operations` (used after
    /// [`Operations::try_expire_client_less`]).
    pub fn mark_cancelled_kill(&mut self, op_key: OperationKey) -> Option<KillDirective> {
        let attempt_key = self.active_by_op.remove(&op_key)?;
        let attempt = self
            .slab
            .get_mut(attempt_key.index, attempt_key.generation)?;
        attempt.owns_operation = false;
        if attempt.backfill_preempted() {
            return None;
        }
        Some(KillDirective {
            worker: attempt.worker,
            attempt_key,
            attempt_id: attempt.id.clone(),
            reason: KillReason::Cancelled,
        })
    }

    fn remove_attempt(&mut self, key: AttemptKey) -> Option<Attempt> {
        let mut attempt = self.slab.remove(key.index, key.generation)?;
        end_live(&mut self.live, key, &mut attempt);
        self.by_id.remove(&attempt.id);
        if self.active_by_op.get(&attempt.operation) == Some(&key) {
            self.active_by_op.remove(&attempt.operation);
        }
        if let Some(list) = self.by_worker.get_mut(&attempt.worker) {
            list.retain(|&entry| entry != key);
            if list.is_empty() {
                self.by_worker.remove(&attempt.worker);
            }
        }
        Some(attempt)
    }
}

fn apply_worker_loss(
    op_key: OperationKey,
    max_worker_loss_retries: NonZeroU32,
    now: Now,
    operations: &mut Operations,
    queue: &mut OperationQueue,
) -> (bool, Option<PublishEvent>) {
    let Some(op) = operations.get_mut(op_key) else {
        return (false, None);
    };
    if op.stage != OperationStage::Running {
        return (false, None);
    }
    if op.retry_counts.worker_loss < max_worker_loss_retries.get() {
        op.retry_counts.worker_loss = op.retry_counts.worker_loss.saturating_add(1);
        operations.requeue(op_key, now, queue);
        (true, None)
    } else {
        let op_name = op.name.clone();
        let losses = op.retry_counts.worker_loss;
        complete_if_running(operations, op_key, queue);
        (
            false,
            Some(PublishEvent::Failed {
                operation: op_key,
                failure: TerminalFailure::WorkerLossExhausted {
                    operation: op_name,
                    losses,
                },
            }),
        )
    }
}

fn usage_kib(bytes: Option<Bytes>) -> Option<u64> {
    bytes.map(|b| b.get().div_ceil(1024)).filter(|&kb| kb > 0)
}

fn operation_exec_snapshot<'a>(
    operations: &'a mut Operations,
    operation: OperationKey,
    history_key: Option<&SketchKey>,
) -> Option<(
    SketchKey,
    OperationName,
    crate::operations::RetryCounts,
    &'a mut OperationPeaks,
)> {
    let op = operations
        .get_mut(operation)
        .filter(|op| op.stage == OperationStage::Running)?;
    Some((
        history_key.cloned().unwrap_or_else(|| {
            SketchKey::for_attempt(
                op.target.as_ref().map(gang_types::TargetLabel::as_str),
                op.mnemonic.as_ref().map(gang_types::Mnemonic::as_str),
                "",
            )
        }),
        op.name.clone(),
        op.retry_counts,
        &mut op.history_peaks,
    ))
}

/// Completes `key` and returns whether it did. It does not when the operation is no longer
/// running: it ended or was requeued since the attempt that finished it started, and then the
/// publication that follows is the only consequence of the attempt.
fn complete_if_running(
    operations: &mut Operations,
    key: OperationKey,
    queue: &mut OperationQueue,
) -> bool {
    operations.complete(key, queue).is_ok()
}

fn finish_worker_deadline(
    attempt_key: AttemptKey,
    operation: OperationKey,
    worker: WorkerKey,
    operations: &mut Operations,
    queue: &mut OperationQueue,
) -> ExecutedOutcome {
    let Some(name) = operations.get(operation).map(|op| op.name.clone()) else {
        return ExecutedOutcome::ReleasedComputeOnly {
            attempt_key,
            operation,
            worker,
        };
    };
    complete_if_running(operations, operation, queue);
    ExecutedOutcome::Failed {
        attempt_key,
        operation,
        worker,
        publish: PublishEvent::Failed {
            operation,
            failure: TerminalFailure::DeadlineExceeded { operation: name },
        },
    }
}

/// Records `report` under `sketch_key` as an attempt of the operation contributing `peaks`, and
/// returns the classified resource kill, if any.
/// Ends `attempt`'s contribution to the live bound of its history key, however it ended.
fn end_live(live: &mut LiveIndex, key: AttemptKey, attempt: &mut Attempt) {
    if let Some(contribution) = attempt.live.take() {
        live.replace(
            &contribution.key,
            key,
            contribution.usage,
            LiveUsage::default(),
        );
    }
}

fn observe_execution(
    sketch: &mut ResourceSketch,
    sketch_key: SketchKey,
    report: &ExecutedReport<'_>,
    assigned: ActionResources,
    peaks: &mut OperationPeaks,
) -> (Option<KillCause>, bool) {
    let kill = classify_kill(
        report.termination.kill(),
        report.usage.oom_kills,
        report.side_channel_memory_failure,
    );
    let peak_memory_kb = usage_kib(report.usage.peak_memory);
    let peak_disk_kb = usage_kib(report.usage.peak_disk);
    // The one derivation of an ending, for memory and disk alike. The kill is judged against the
    // reservation the attempt was assigned, not the ledger's, which grows with the working set
    // the attempt reports. A kill past it proves the operation needed more than the peak it
    // reached; without a measured peak, more than that reservation. A kill at or inside it says
    // the pool ran short, not that this action needed more: like a stop it teaches nothing,
    // since its truncated peak could only lower the estimate and its reservation would ratchet
    // it. So does an unmeasured kill of an unreserved resource, which proves nothing.
    let ending = match (kill, report.termination) {
        (Some(cause), _) => {
            let resource = cause.resource();
            let (measured, reserved) = match resource {
                KillResource::Memory => (peak_memory_kb, assigned.memory),
                KillResource::Disk => (peak_disk_kb, assigned.disk),
            };
            let reserved_kb = reserved.get().div_ceil(1024);
            let exceeded_kb = match measured {
                None => NonZeroU64::new(reserved_kb),
                Some(peak_kb) if peak_kb > reserved_kb => NonZeroU64::new(peak_kb),
                Some(_) => None,
            };
            exceeded_kb.map_or(Ending::Stopped, |exceeded_kb| Ending::Killed {
                resource,
                exceeded_kb,
            })
        }
        (None, Termination::Exited) => Ending::Exited,
        (None, _) => Ending::Stopped,
    };
    let (cpu_millicores, starved_dropped) =
        attempt_cpu_millicores(&report.usage, assigned.cpu_millicores);
    sketch.observe(
        sketch_key,
        &Observation {
            peak_memory_kb: peak_memory_kb.unwrap_or(0),
            cpu_millicores,
            peak_disk_kb: peak_disk_kb.unwrap_or(0),
            ending,
            now_s: report.now.wall.as_unix_millis() / 1000,
        },
        peaks,
    );
    (kill, ending == Ending::Exited && starved_dropped)
}

fn executed_escalation_outcome(
    attempt_key: AttemptKey,
    operation: OperationKey,
    worker: WorkerKey,
    cause: KillCause,
    escalation: Result<ActionResources, PublishEvent>,
) -> ExecutedOutcome {
    match escalation {
        Ok(next_reservation) => ExecutedOutcome::EscalatedRequeue {
            attempt_key,
            operation,
            worker,
            cause,
            next_reservation,
        },
        Err(publish) => ExecutedOutcome::Failed {
            attempt_key,
            operation,
            worker,
            publish,
        },
    }
}

fn release_completed_reservation(attempt: &Attempt, workers: &mut WorkerRegistry) {
    if attempt.phase == AttemptPhase::Executed {
        let _ = workers.on_attempt_completed(attempt.worker, attempt.reservation.disk);
    } else {
        let _ = workers.on_attempt_aborted(
            attempt.worker,
            attempt.reservation,
            attempt.tier,
            attempt.cpu_reservation.guaranteed,
            attempt.cpu_reservation.assign_seq,
        );
    }
}

fn apply_escalation(
    operation: OperationKey,
    decision: EscalationDecision,
    now: Now,
    operations: &mut Operations,
    queue: &mut OperationQueue,
) -> Result<ActionResources, PublishEvent> {
    match decision {
        EscalationDecision::Retry {
            next_reservation,
            resource,
            ..
        } => {
            if let Some(op) = operations.get_mut(operation) {
                op.reservation = next_reservation;
                op.expected_cpu_millicores = op
                    .expected_cpu_millicores
                    .min(next_reservation.cpu_millicores);
                op.cpu_weight =
                    crate::qos::weight_for_reservation(op.priority, op.reservation.cpu_millicores);
                match resource {
                    KillResource::Memory => {
                        op.retry_counts.memory_steps =
                            op.retry_counts.memory_steps.saturating_add(1);
                        op.escalated_memory = next_reservation.memory;
                    }
                    KillResource::Disk => {
                        op.retry_counts.disk_steps = op.retry_counts.disk_steps.saturating_add(1);
                        op.escalated_disk = next_reservation.disk;
                    }
                }
            }
            operations.requeue(operation, now, queue);
            Ok(next_reservation)
        }
        EscalationDecision::Fail(failure) => {
            complete_if_running(operations, operation, queue);
            Err(PublishEvent::Failed {
                operation,
                failure: TerminalFailure::Escalation(failure),
            })
        }
    }
}

fn scratch_completion(
    attempt_key: AttemptKey,
    attempt: &Attempt,
    required: NonZeroBytes,
    profile: &ActionProfile,
    (actions, capacity, workers, now): (&ActionsConfig, &CapacityCatalog, &WorkerRegistry, Now),
    operations: &mut Operations,
    queue: &mut OperationQueue,
) -> CompletedOutcome {
    let Some(op) = operations.get(attempt.operation) else {
        return CompletedOutcome::Ignored;
    };
    let input = EscalationInput {
        action: &op.name,
        cause: KillCause::ScratchQuota,
        measured_peak_kb: Some(required.as_u64().div_ceil(1024)),
        current_reservation: attempt.reservation,
        cpu_before_memory_fit: profile.cpu_before_memory_fit,
        floors: profile.floors,
        candidates: profile.admitted(capacity.current(), &op.environment, workers),
        retry_counts: op.retry_counts,
    };
    apply_scratch_escalation(
        attempt_key,
        attempt,
        evaluate_escalation(&input, actions, capacity),
        now,
        operations,
        queue,
    )
}

fn apply_scratch_escalation(
    attempt_key: AttemptKey,
    attempt: &Attempt,
    decision: EscalationDecision,
    now: Now,
    operations: &mut Operations,
    queue: &mut OperationQueue,
) -> CompletedOutcome {
    let operation = attempt.operation;
    match apply_escalation(operation, decision, now, operations, queue) {
        Ok(_) => CompletedOutcome::EscalatedRequeue {
            attempt_key,
            operation,
        },
        Err(publish) => CompletedOutcome::Failed {
            attempt_key,
            operation,
            worker: attempt.worker,
            publish,
        },
    }
}

fn record_successful_completion(
    attempt: &Attempt,
    now: Now,
    execution_timestamps: Option<(Timestamp, Timestamp)>,
    operations: &Operations,
    durations: &mut ActionDurations,
    rates: &mut SourceRates,
) {
    let timing = execution_timestamps.and_then(|(start, end)| execution_timing(start, end));
    let Some(op) = operations.get(attempt.operation) else {
        return;
    };
    let target = op
        .target
        .as_ref()
        .map_or("", gang_types::TargetLabel::as_str);
    let mnemonic = op
        .mnemonic
        .as_ref()
        .map_or("", gang_types::Mnemonic::as_str);
    if let (Some(duration), Some((_, completed_at))) = (timing, execution_timestamps) {
        let execution_ms = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
        let slot = now
            .tick
            .saturating_duration_since(attempt.dispatched_at.tick);
        let slot_ms = u64::try_from(slot.as_millis()).unwrap_or(u64::MAX);
        durations.record_attempt(target, mnemonic, execution_ms, slot_ms, completed_at);
    }
    let preferred_fleet = op.candidates.iter().next().unwrap_or(0);
    rates.record(
        op.source,
        preferred_fleet,
        attempt.reservation,
        timing,
        now.tick,
    );
}

fn handle_worker_failure(
    attempt_key: AttemptKey,
    attempt: &Attempt,
    failure: WorkerFailure,
    (actions, now): (&ActionsConfig, Now),
    operations: &mut Operations,
    queue: &mut OperationQueue,
) -> CompletedOutcome {
    if !matches!(failure.code, WorkerFailureCode::Permanent(_))
        && let Some(op) = operations.get_mut(attempt.operation)
        && op.retry_counts.generic < actions.max_job_retries.get()
    {
        op.retry_counts.generic = op.retry_counts.generic.saturating_add(1);
        let retries_used = op.retry_counts.generic;
        operations.requeue(attempt.operation, now, queue);
        return CompletedOutcome::GenericRetry {
            attempt_key,
            operation: attempt.operation,
            worker: attempt.worker,
            retries_used,
        };
    }
    finish_completion_failure(
        attempt_key,
        attempt,
        TerminalFailure::Worker(Arc::new(failure)),
        operations,
        queue,
    )
}

fn finish_completion_failure(
    attempt_key: AttemptKey,
    attempt: &Attempt,
    failure: TerminalFailure,
    operations: &mut Operations,
    queue: &mut OperationQueue,
) -> CompletedOutcome {
    complete_if_running(operations, attempt.operation, queue);
    CompletedOutcome::Failed {
        attempt_key,
        operation: attempt.operation,
        worker: attempt.worker,
        publish: PublishEvent::Failed {
            operation: attempt.operation,
            failure,
        },
    }
}

/// The CPU statistic an attempt contributes to learned history: its lifetime average, or `None`
/// when CPU was not measured or co-residents starved the attempt below its assigned CPU share.
/// Upward learning (`average >= assigned_cpu_millicores`) is never suppressed.
fn attempt_cpu_millicores(
    usage: &AttemptUsage,
    assigned_cpu_millicores: u64,
) -> (Option<u64>, bool) {
    let Some(cpu_time) = usage.cpu_time else {
        return (None, false);
    };
    let Some(average) = average_cpu_millicores(cpu_time, usage.wall_time) else {
        return (None, false);
    };
    if usage.cpu_starved && average < assigned_cpu_millicores {
        return (None, true);
    }
    (Some(average), false)
}

fn average_cpu_millicores(cpu_time: Duration, wall_time: Duration) -> Option<u64> {
    let wall_ns = wall_time.as_nanos();
    if wall_ns == 0 {
        return None;
    }
    let millicores = cpu_time
        .as_nanos()
        .saturating_mul(1_000)
        .checked_div(wall_ns)?;
    Some(u64::try_from(millicores).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use gang_config::HistoryWindow;
    use gang_types::{
        CpuWeight, Digest, FleetActionPolicy, FleetCatalog, FleetName, FleetProperties, InstanceId,
        Isa, Mnemonic, Percent, Resources, SourceId, TargetLabel,
    };

    use super::*;
    use crate::fitting::ClientFloors;
    use crate::operations::{AdmitOutcome, NewOperation, canonical_platform_key};
    use crate::placement::place_operation;
    use crate::sketch::{Budget, Entry, Policy};
    use crate::workers::WorkerRegistration;

    fn now(secs: u64) -> Now {
        Now {
            tick: Tick::from_elapsed(Duration::from_secs(secs)),
            wall: Timestamp::from_unix_millis(secs * 1_000),
        }
    }

    fn catalog() -> FleetCatalog {
        FleetCatalog::try_new(vec![FleetProperties::new(
            &FleetName::try_new("build-x86").expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("env"),
            Resources {
                vcpus: 8,
                memory: Bytes::gib(16),
                disk: Bytes::gib(100),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        )])
        .expect("catalog")
    }

    fn register_worker(reg: &mut WorkerRegistry, instance: &str, seed: u8) -> WorkerKey {
        reg.register(
            now(1),
            "0.3.9",
            false,
            WorkerRegistration {
                effective_max_inflight: None,
                instance: Arc::new(InstanceId::try_new(instance).expect("instance")),
                instance_type: None,
                fleet: FleetName::try_new("build-x86").expect("fleet"),
                gang_version: "0.3.9".to_owned(),
                properties: BTreeMap::new(),
                capacity: ActionResources {
                    cpu_millicores: 16_000,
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
                environment: Some("host:test".parse().expect("identity")),
                uuid_bytes: [seed; 16],
            },
        )
        .expect("register")
    }

    fn admit_test_op(
        ops: &mut Operations,
        queue: &mut OperationQueue,
        name: &str,
        priority: i32,
        reservation: ActionResources,
    ) -> (OperationKey, ActionProfile) {
        let AdmitOutcome::Inserted { key, .. } = ops.admit(
            NewOperation {
                name: OperationName::try_new(name).expect("name"),
                action_digest: Digest::from_bytes(name.as_bytes()),
                platform_key: canonical_platform_key([("ISA", "x86-64")]),
                skip_cache_lookup: false,
                do_not_cache: false,
                source: SourceId::from_identity_str("local:alice"),
                build: None,
                target: Some(TargetLabel::try_new("//pkg:target").expect("target")),
                mnemonic: Some(Mnemonic::try_new("Rustc").expect("mnemonic")),
                candidates: gang_types::FleetSet::try_from_indices([0]).expect("candidates"),
                environment: "host:test".parse().expect("identity"),
                priority,
                has_explicit_cpu_floor: false,
                reservation,
                expected_cpu_millicores: reservation.cpu_millicores,
                learned_reservation: None,
                initial_watchers: 1,
            },
            now(1),
            queue,
        ) else {
            panic!("insert");
        };
        let profile = ActionProfile {
            history: crate::fitting::HistoryKeys::for_request(
                Some("//pkg:target"),
                Some("Rustc"),
                "cmd",
            ),
            floors: ClientFloors::default(),
            requested: reservation,
            cpu_demand: None,
            cpu_before_memory_fit: reservation.cpu_millicores,
            fitted_fleet: 0,
            matching: gang_types::FleetSet::try_from_indices([0]).expect("matching"),
            memory_demand: crate::sketch::MemoryDemand::default(),
        };
        (key, profile)
    }

    fn sketch() -> ResourceSketch {
        ResourceSketch::with_shards(
            Policy {
                headroom_percent: 20,
                cpu_reservation_percentile: Percent::from_percent(50),
                classes: Vec::new(),
                reserve_cpu: true,
                reserve_memory: true,
                reserve_disk: true,
                min_cpu_millicores: NonZeroU64::new(25).expect("nonzero"),
            },
            Budget {
                target: 8,
                mnemonic: 8,
                command: 8,
                probation: 8,
            },
            Duration::from_hours(24),
            Duration::from_hours(24),
            1,
        )
    }

    #[test]
    fn decline_disk_shortage_sets_hold_and_requeues_without_spending_retry() {
        let cat = catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let w = register_worker(&mut workers, "i-1", 1);
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let mut attempts = Attempts::new();

        let res = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(8),
        };
        let (op, _) = admit_test_op(&mut ops, &mut queue, "operations/op1", 100, res);
        let assigned = place_operation(op, &mut ops, &mut queue, &mut workers).expect("place");
        let aid = AttemptId::from_random_bytes([1; 16]);
        attempts
            .dispatch(
                assigned,
                aid.clone(),
                now(2),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("dispatch");

        assert_eq!(workers.get(w).expect("w").ledger.reserved(), res);

        let decline = attempts.on_decline(
            &aid,
            DeclineReason::DiskShortage,
            now(3),
            &mut ops,
            &mut queue,
            &mut workers,
        );
        assert!(matches!(
            decline,
            DeclineOutcome::Requeued {
                disk_hold_set: true,
                ..
            }
        ));
        assert!(workers.get(w).expect("w").has_disk_hold());
        assert_eq!(
            workers.get(w).expect("w").ledger.reserved(),
            ActionResources::default()
        );
        assert_eq!(ops.get(op).expect("op").stage, OperationStage::Queued);
        assert_eq!(
            ops.get(op).expect("op").retry_counts,
            crate::operations::RetryCounts::default()
        );
        // Worker cannot be placed while disk_hold is active; keepalive clears it.
        assert!(place_operation(op, &mut ops, &mut queue, &mut workers).is_none());
        assert_eq!(workers.on_keepalive(w, now(5), None, None), Some(true));
        assert!(place_operation(op, &mut ops, &mut queue, &mut workers).is_some());
    }

    fn normal_usage() -> AttemptUsage {
        AttemptUsage {
            cpu_pressure: None,
            io_pressure: None,
            cpu_starved: false,
            peak_memory: Some(Bytes::gib(2)),
            peak_disk: Some(Bytes::gib(1)),
            cpu_time: Some(Duration::from_secs(12)),
            wall_time: Duration::from_secs(6),
            oom_kills: 0,
        }
    }

    fn estimators() -> (ActionDurations, SourceRates) {
        let durations = ActionDurations::new(
            std::num::NonZeroUsize::new(16).expect("16"),
            HistoryWindow::from_units(1),
        );
        let rates = SourceRates::new(&gang_config::ScalingConfig::default(), 1).expect("rates");
        (durations, rates)
    }

    struct TestEnv {
        cap: CapacityCatalog,
        workers: WorkerRegistry,
        worker: WorkerKey,
        ops: Operations,
        queue: OperationQueue,
        attempts: Attempts,
        sk: ResourceSketch,
        actions: ActionsConfig,
        durations: ActionDurations,
        rates: SourceRates,
    }

    fn setup_env() -> TestEnv {
        let cat = catalog();
        let cap = CapacityCatalog::new(cat.clone(), Percent::from_percent(90));
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let worker = register_worker(&mut workers, "i-1", 2);
        let (durations, rates) = estimators();
        TestEnv {
            cap,
            workers,
            worker,
            ops: Operations::new(),
            queue: OperationQueue::new(1).expect("queue"),
            attempts: Attempts::new(),
            sk: sketch(),
            actions: ActionsConfig::default(),
            durations,
            rates,
        }
    }

    fn test_failure(code: WorkerFailureCode, message: &str) -> WorkerFailure {
        WorkerFailure {
            code,
            message: message.to_owned(),
            details: vec![WorkerFailureDetail {
                type_url: "type.googleapis.com/example.WorkerDetail".to_owned(),
                value: message.as_bytes().to_vec(),
            }],
        }
    }

    fn complete_attempt(
        env: &mut TestEnv,
        op: OperationKey,
        seed: u8,
        profile: &ActionProfile,
        status: CompletionStatus,
    ) -> CompletedOutcome {
        let assigned =
            place_operation(op, &mut env.ops, &mut env.queue, &mut env.workers).expect("place");
        let id = AttemptId::from_random_bytes([seed; 16]);
        let dispatch_time = u64::from(seed);
        env.attempts
            .dispatch(
                assigned,
                id.clone(),
                now(dispatch_time),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("dispatch");
        env.attempts
            .on_accept(&id, now(dispatch_time + 1), &env.ops);
        env.attempts.on_completed(
            CompletedReport {
                attempt_id: &id,
                now: now(dispatch_time + 2),
                status,
                profile,
                execution_timestamps: None,
            },
            &env.actions,
            &env.cap,
            &mut env.ops,
            &mut env.queue,
            &mut env.workers,
            &mut env.durations,
            &mut env.rates,
        )
    }

    #[test]
    fn scratch_quota_grows_the_next_reservation_even_after_generic_budget_is_spent() {
        use crate::escalation::EscalationFailureReason;

        let mut env = setup_env();
        env.actions.max_job_retries = NonZeroU32::MIN;
        env.actions.disk.max_steps = NonZeroU32::MIN;
        let (op, profile) = admit_test_op(
            &mut env.ops,
            &mut env.queue,
            "operations/scratch-growth",
            100,
            ActionResources {
                cpu_millicores: 1_000,
                memory: Bytes::gib(1),
                disk: Bytes::gib(1),
            },
        );
        let _ = complete_attempt(
            &mut env,
            op,
            2,
            &profile,
            CompletionStatus::Failed(test_failure(WorkerFailureCode::Retryable(14), "transient")),
        );
        let outcome = complete_attempt(
            &mut env,
            op,
            5,
            &profile,
            CompletionStatus::ScratchQuota(NonZeroBytes::gib(6)),
        );
        assert!(matches!(outcome, CompletedOutcome::EscalatedRequeue { .. }));
        let retried = env.ops.get(op).expect("operation");
        assert!(retried.reservation.disk >= Bytes::gib(6));
        assert_eq!(retried.retry_counts.generic, 1);
        assert_eq!(retried.retry_counts.disk_steps, 1);
        assert!(!env.workers.get(env.worker).unwrap().has_disk_hold());
        let exhausted = complete_attempt(
            &mut env,
            op,
            8,
            &profile,
            CompletionStatus::ScratchQuota(NonZeroBytes::gib(12)),
        );
        assert!(matches!(
            exhausted,
            CompletedOutcome::Failed {
                publish: PublishEvent::Failed {
                    failure: TerminalFailure::Escalation(EscalationFailure {
                        cause: KillCause::ScratchQuota,
                        reason: EscalationFailureReason::StepBudgetExhausted,
                        ..
                    }),
                    ..
                },
                ..
            }
        ));
    }

    #[test]
    fn worker_completion_respects_retry_class_and_preserves_terminal_status() {
        for code in [
            WorkerFailureCode::Retryable(2),
            WorkerFailureCode::Retryable(4),
            WorkerFailureCode::Retryable(8),
            WorkerFailureCode::Retryable(13),
            WorkerFailureCode::Retryable(14),
            WorkerFailureCode::DiskShortage,
            WorkerFailureCode::Permanent(9),
            WorkerFailureCode::Permanent(15),
        ] {
            let mut env = setup_env();
            env.actions.max_job_retries = NonZeroU32::MIN;
            let (op, profile) = admit_test_op(
                &mut env.ops,
                &mut env.queue,
                "operations/worker-failure",
                100,
                ActionResources {
                    cpu_millicores: 1_000,
                    memory: Bytes::gib(1),
                    disk: Bytes::gib(1),
                },
            );
            let status = test_failure(code, "first failure");
            let first = complete_attempt(
                &mut env,
                op,
                2,
                &profile,
                CompletionStatus::Failed(status.clone()),
            );
            let permanent = matches!(code, WorkerFailureCode::Permanent(_));
            let (expected, terminal, retries) = if permanent {
                (status, first, 0)
            } else {
                assert!(matches!(
                    first,
                    CompletedOutcome::GenericRetry {
                        retries_used: 1,
                        ..
                    }
                ));
                assert_eq!(
                    env.ops.get(op).expect("operation").stage,
                    OperationStage::Queued
                );
                if code == WorkerFailureCode::DiskShortage {
                    assert_eq!(
                        env.workers.on_keepalive(env.worker, now(4), None, None),
                        Some(true),
                        "disk-shortage retry must hold the worker until keepalive"
                    );
                } else {
                    assert!(
                        !env.workers.get(env.worker).expect("worker").has_disk_hold(),
                        "retryable status {code:?} must not hold the worker"
                    );
                }
                let last = test_failure(code, "last failure");
                let terminal = complete_attempt(
                    &mut env,
                    op,
                    5,
                    &profile,
                    CompletionStatus::Failed(last.clone()),
                );
                (last, terminal, 1)
            };
            assert!(
                matches!(terminal, CompletedOutcome::Failed {
                publish: PublishEvent::Failed { failure: TerminalFailure::Worker(failure), .. }, ..
            } if *failure == expected),
                "worker status {code:?} must be preserved"
            );
            let operation = env.ops.get(op).expect("operation");
            assert_eq!(operation.stage, OperationStage::Completed);
            assert_eq!(operation.retry_counts.generic, retries);
        }
    }

    #[test]
    fn missing_blobs_finish_without_retry_and_release_resources() {
        let mut env = setup_env();
        let resources = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(8),
        };
        let (op, profile) = admit_test_op(
            &mut env.ops,
            &mut env.queue,
            "operations/missing",
            100,
            resources,
        );
        let assigned =
            place_operation(op, &mut env.ops, &mut env.queue, &mut env.workers).expect("place");
        let id = AttemptId::from_random_bytes([43; 16]);
        env.attempts
            .dispatch(
                assigned,
                id.clone(),
                now(2),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("dispatch");
        env.attempts.on_accept(&id, now(3), &env.ops);
        let digest = Digest::from_bytes(b"missing");
        let outcome = env.attempts.on_completed(
            CompletedReport {
                attempt_id: &id,
                now: now(4),
                status: CompletionStatus::MissingBlobs {
                    digests: vec![digest],
                    failure: test_failure(WorkerFailureCode::Permanent(9), "missing"),
                },
                profile: &profile,
                execution_timestamps: None,
            },
            &env.actions,
            &env.cap,
            &mut env.ops,
            &mut env.queue,
            &mut env.workers,
            &mut env.durations,
            &mut env.rates,
        );
        assert!(
            matches!(outcome, CompletedOutcome::Failed { publish: PublishEvent::Failed { failure: TerminalFailure::MissingBlobs { digests, .. }, .. }, .. } if digests == vec![digest])
        );
        assert_eq!(env.ops.get(op).expect("operation").retry_counts.generic, 0);
        assert_eq!(
            env.workers
                .get(env.worker)
                .expect("worker")
                .ledger
                .reserved(),
            ActionResources::default()
        );
    }

    #[test]
    fn worker_deadline_finishes_without_retry() {
        let mut env = setup_env();
        let resources = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(8),
        };
        let (op, profile) = admit_test_op(
            &mut env.ops,
            &mut env.queue,
            "operations/timeout",
            100,
            resources,
        );
        let assigned =
            place_operation(op, &mut env.ops, &mut env.queue, &mut env.workers).expect("place");
        let id = AttemptId::from_random_bytes([42; 16]);
        env.attempts
            .dispatch(
                assigned,
                id.clone(),
                now(2),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("dispatch");
        env.attempts.on_accept(&id, now(3), &env.ops);
        let outcome = env.attempts.on_executed(
            &ExecutedReport {
                attempt_id: &id,
                now: now(4),
                usage: normal_usage(),
                termination: Termination::DeadlineExceeded,
                side_channel_memory_failure: false,
                profile: &profile,
            },
            &env.actions,
            &env.cap,
            &mut env.sk,
            &mut env.ops,
            &mut env.queue,
            &mut env.workers,
        );
        assert!(matches!(
            outcome,
            ExecutedOutcome::Failed {
                publish: PublishEvent::Failed {
                    failure: TerminalFailure::DeadlineExceeded { .. },
                    ..
                },
                ..
            }
        ));
        assert_eq!(env.ops.get(op).expect("operation").retry_counts.generic, 0);
        assert_eq!(
            env.workers
                .get(env.worker)
                .expect("worker")
                .ledger
                .reserved()
                .disk,
            resources.disk
        );
        let completed = env.attempts.on_completed(
            CompletedReport {
                attempt_id: &id,
                now: now(5),
                status: CompletionStatus::Failed(test_failure(
                    WorkerFailureCode::Retryable(4),
                    "timed out",
                )),
                profile: &profile,
                execution_timestamps: None,
            },
            &env.actions,
            &env.cap,
            &mut env.ops,
            &mut env.queue,
            &mut env.workers,
            &mut env.durations,
            &mut env.rates,
        );
        assert!(matches!(
            completed,
            CompletedOutcome::ReleasedDiskOnly { .. }
        ));
        assert_eq!(
            env.workers
                .get(env.worker)
                .expect("worker")
                .ledger
                .reserved(),
            ActionResources::default()
        );
    }

    #[test]
    fn preempted_worker_loss_requeues_without_consuming_retry_budget() {
        let mut env = setup_env();
        let (op, _) = admit_test_op(
            &mut env.ops,
            &mut env.queue,
            "operations/lost",
            100,
            ActionResources {
                cpu_millicores: 1_000,
                memory: Bytes::gib(1),
                disk: Bytes::gib(1),
            },
        );
        let assigned =
            place_operation(op, &mut env.ops, &mut env.queue, &mut env.workers).expect("place");
        let key = env
            .attempts
            .dispatch(
                assigned,
                AttemptId::from_random_bytes([43; 16]),
                now(2),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("dispatch");
        assert!(
            env.attempts
                .preempt_backfill(key, now(12).tick, BackfillStop::Shadow, &mut env.ops)
                .is_some()
        );
        let loss = env.attempts.on_worker_lost(
            env.worker,
            NonZeroU32::MIN,
            now(13),
            &mut env.ops,
            &mut env.queue,
        );
        assert_eq!(loss.preempted, vec![op]);
        assert!(loss.failed.is_empty());
        let operation = env.ops.get(op).expect("operation");
        assert_eq!(
            operation.queued_at,
            now(13),
            "queue wait restarts at the requeue"
        );
        assert_eq!(
            operation.queued_since,
            now(1),
            "aging still measures from first admission"
        );
        assert_eq!(operation.stage, OperationStage::Queued);
        assert_eq!(operation.retry_counts.worker_loss, 0);
        let retry =
            place_operation(op, &mut env.ops, &mut env.queue, &mut env.workers).expect("re-place");
        let retry_key = env
            .attempts
            .dispatch(
                retry,
                AttemptId::from_random_bytes([44; 16]),
                now(20),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("redispatch");
        let retry = env.attempts.get(retry_key).expect("retry attempt");
        assert_eq!(
            retry.queued_at,
            now(13),
            "the retry's monotonic and wall queue entry are the requeue pair"
        );
        assert_eq!(
            retry.with_queue_phases(ExecutionTimes::default(), now(30).wall),
            ExecutionTimes {
                queued: Phase::reported(now(13).wall, now(20).wall),
                whole: Phase::reported(now(13).wall, now(30).wall),
                ..ExecutionTimes::default()
            },
            "the retry's queue phase starts at the requeue"
        );
    }

    fn dispatch_test_backfill(
        env: &mut TestEnv,
        res: ActionResources,
    ) -> (OperationKey, ActionProfile, AttemptId, AttemptKey) {
        let (op, profile) = admit_test_op(
            &mut env.ops,
            &mut env.queue,
            "operations/backfill",
            100,
            res,
        );
        let assigned =
            place_operation(op, &mut env.ops, &mut env.queue, &mut env.workers).expect("place");
        let id = AttemptId::from_random_bytes([42; 16]);
        let key = env
            .attempts
            .dispatch(
                assigned,
                id.clone(),
                now(2),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("dispatch");
        (op, profile, id, key)
    }

    #[test]
    fn backfill_preemption_retains_reservations_and_requeues_on_completion() {
        let mut env = setup_env();
        let res = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(8),
        };
        let (op, profile, id, key) = dispatch_test_backfill(&mut env, res);
        assert!(
            env.attempts
                .preempt_backfill(key, now(12).tick, BackfillStop::Shadow, &mut env.ops)
                .is_some()
        );
        assert!(
            env.attempts
                .preempt_backfill(key, now(12).tick, BackfillStop::Shadow, &mut env.ops)
                .is_none()
        );
        assert_eq!(env.ops.get(op).expect("op").backfill_preemptions, 1);
        assert_eq!(
            env.workers
                .get(env.worker)
                .expect("worker")
                .ledger
                .reserved(),
            res
        );
        assert_preempted_deadlines_are_stale(&mut env, key);
        assert_preempted_execution_releases_compute(&mut env, &id, &profile);
        assert_eq!(env.ops.get(op).expect("op").stage, OperationStage::Running);
        assert!(env.attempts.get(key).expect("attempt").owns_operation());
        assert_eq!(
            env.workers
                .get(env.worker)
                .expect("worker")
                .ledger
                .reserved()
                .disk,
            res.disk
        );
        let result = env.attempts.on_completed(
            CompletedReport {
                attempt_id: &id,
                now: now(12),
                status: CompletionStatus::Failed(WorkerFailure {
                    code: WorkerFailureCode::Permanent(1),
                    message: String::new(),
                    details: Vec::new(),
                }),
                profile: &profile,
                execution_timestamps: None,
            },
            &env.actions,
            &env.cap,
            &mut env.ops,
            &mut env.queue,
            &mut env.workers,
            &mut env.durations,
            &mut env.rates,
        );
        assert!(
            matches!(result, CompletedOutcome::BackfillPreempted { wasted_cpu: Some(cpu), requeued: true, .. } if Some(cpu) == normal_usage().cpu_time)
        );
        assert_eq!(env.ops.get(op).expect("op").stage, OperationStage::Queued);
        assert_eq!(
            env.workers
                .get(env.worker)
                .expect("worker")
                .ledger
                .reserved(),
            ActionResources::default()
        );
        assert_eq!(env.attempts.completed_count(), 0);
        let sketch_key = SketchKey::for_attempt(Some("//pkg:target"), Some("Rustc"), "cmd");
        assert!(env.sk.lookup(&sketch_key, 11).is_none());
    }

    fn assert_preempted_deadlines_are_stale(env: &mut TestEnv, key: AttemptKey) {
        assert!(matches!(
            env.attempts.on_ack_timeout(
                key,
                NonZeroU32::MIN,
                now(13),
                &mut env.ops,
                &mut env.queue,
                &mut env.workers
            ),
            AckTimeoutOutcome::Stale
        ));
        assert!(matches!(
            env.attempts
                .on_attempt_deadline(key, &mut env.ops, &mut env.queue, &mut env.workers),
            AttemptDeadlineOutcome::Stale
        ));
    }

    fn assert_preempted_execution_releases_compute(
        env: &mut TestEnv,
        id: &AttemptId,
        profile: &ActionProfile,
    ) {
        assert!(matches!(
            env.attempts.on_executed(
                &ExecutedReport {
                    attempt_id: id,
                    now: now(10),
                    usage: normal_usage(),
                    termination: Termination::DeadlineExceeded,
                    side_channel_memory_failure: false,
                    profile,
                },
                &env.actions,
                &env.cap,
                &mut env.sk,
                &mut env.ops,
                &mut env.queue,
                &mut env.workers
            ),
            ExecutedOutcome::ReleasedComputeOnly { .. }
        ));
    }

    #[test]
    fn executed_releases_compute_early_while_holding_disk_until_completed() {
        let mut env = setup_env();
        let res = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(8),
        };
        let (op, profile) = admit_test_op(&mut env.ops, &mut env.queue, "operations/op1", 100, res);
        let assigned =
            place_operation(op, &mut env.ops, &mut env.queue, &mut env.workers).expect("place");
        let aid = AttemptId::from_random_bytes([2; 16]);
        let akey = env
            .attempts
            .dispatch(
                assigned,
                aid.clone(),
                now(2),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("dispatch");

        assert!(matches!(
            env.attempts.on_accept(&aid, now(3), &env.ops),
            AcceptOutcome::Accepted {
                publish: Some(PublishEvent::Executing { .. }),
                ..
            }
        ));
        assert_eq!(
            env.attempts.latest_attempt_deadline(env.worker),
            Some(Timestamp::from_unix_millis(602_000))
        );

        let executed = env.attempts.on_executed(
            &ExecutedReport {
                attempt_id: &aid,
                now: now(10),
                usage: normal_usage(),
                termination: Termination::Exited,
                side_channel_memory_failure: false,
                profile: &profile,
            },
            &env.actions,
            &env.cap,
            &mut env.sk,
            &mut env.ops,
            &mut env.queue,
            &mut env.workers,
        );
        assert!(matches!(
            executed,
            ExecutedOutcome::AwaitingCompletion { attempt_key, .. } if attempt_key == akey
        ));
        assert_eq!(
            env.workers.get(env.worker).expect("w").ledger.reserved(),
            ActionResources {
                cpu_millicores: 0,
                memory: Bytes::new(0),
                disk: Bytes::gib(8),
            }
        );
        assert_eq!(env.attempts.worker_attempts(env.worker), &[akey]);
        let key = SketchKey::for_attempt(Some("//pkg:target"), Some("Rustc"), "cmd");
        assert!(env.sk.lookup(&key, 11).is_some());

        let completed = env.attempts.on_completed(
            CompletedReport {
                attempt_id: &aid,
                now: now(12),
                status: CompletionStatus::Ok,
                profile: &profile,
                execution_timestamps: Some((
                    Timestamp::from_unix_millis(3_000),
                    Timestamp::from_unix_millis(9_000),
                )),
            },
            &env.actions,
            &env.cap,
            &mut env.ops,
            &mut env.queue,
            &mut env.workers,
            &mut env.durations,
            &mut env.rates,
        );
        assert!(matches!(
            completed,
            CompletedOutcome::Completed {
                publish: PublishEvent::Completed { .. },
                ..
            }
        ));
        assert_eq!(env.attempts.completed_count(), 1);
        assert_eq!(
            env.workers.get(env.worker).expect("w").ledger.reserved(),
            ActionResources::default()
        );
        assert_success_estimators(&mut env, Timestamp::from_unix_millis(12_000));
    }

    fn assert_success_estimators(env: &mut TestEnv, wall: Timestamp) {
        assert_eq!(
            env.durations.expected("//pkg:target", "Rustc", wall),
            Some(Duration::from_secs(6))
        );
        let mut rate_rows = Vec::new();
        env.rates.snapshot_into(&mut rate_rows);
        assert_eq!(rate_rows.len(), 1);
    }

    /// Dispatches and executes one more attempt of a fresh operation with `usage`.
    fn execute_with_usage(env: &mut TestEnv, seed: u8, usage: AttemptUsage) {
        let res = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(8),
        };
        let name = format!("operations/op{seed}");
        let (op, profile) = admit_test_op(&mut env.ops, &mut env.queue, &name, 100, res);
        let assigned =
            place_operation(op, &mut env.ops, &mut env.queue, &mut env.workers).expect("place");
        let aid = AttemptId::from_random_bytes([seed; 16]);
        env.attempts
            .dispatch(
                assigned,
                aid.clone(),
                now(2),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("dispatch");
        env.attempts.on_accept(&aid, now(3), &env.ops);
        let _ = env.attempts.on_executed(
            &ExecutedReport {
                attempt_id: &aid,
                now: now(10),
                usage,
                termination: Termination::Exited,
                side_channel_memory_failure: false,
                profile: &profile,
            },
            &env.actions,
            &env.cap,
            &mut env.sk,
            &mut env.ops,
            &mut env.queue,
            &mut env.workers,
        );
    }

    /// The learned CPU reservation for the test target, in millicores.
    fn learned_cpu(env: &mut TestEnv) -> u64 {
        let key = SketchKey::for_attempt(Some("//pkg:target"), Some("Rustc"), "cmd");
        let entry = env.sk.lookup(&key, 11).expect("learned entry");
        env.sk
            .shape(&entry, LiveUsage::default())
            .cpu_count
            .unwrap_or(0)
    }

    /// Learned CPU reservation after one executed attempt with the given CPU readings.
    fn learned_cpu_millicores(cpu_time: Duration, wall_time: Duration) -> u64 {
        let mut env = setup_env();
        let usage = AttemptUsage {
            cpu_time: Some(cpu_time),
            wall_time,
            ..normal_usage()
        };
        execute_with_usage(&mut env, 2, usage);
        learned_cpu(&mut env)
    }

    #[test]
    fn learned_cpu_is_lifetime_average_plus_headroom() {
        // 250m lifetime average + 20% headroom = 300m.
        assert_eq!(
            learned_cpu_millicores(Duration::from_secs(1), Duration::from_secs(4)),
            300
        );
        // 1,000m lifetime average + 20% headroom = 1,200m.
        assert_eq!(
            learned_cpu_millicores(Duration::from_secs(4), Duration::from_secs(4)),
            1_200
        );
        // Near-zero measured CPU still reserves the configured minimum floor (25m).
        assert_eq!(
            learned_cpu_millicores(Duration::from_millis(1), Duration::from_secs(10)),
            25
        );
    }

    #[test]
    fn starved_attempt_teaches_nothing_about_cpu_while_keeping_memory_and_disk() {
        let mut env = setup_env();
        let uncontended = AttemptUsage {
            cpu_time: Some(Duration::from_secs(24)),
            wall_time: Duration::from_secs(6),
            peak_memory: Some(Bytes::gib(2)),
            peak_disk: Some(Bytes::gib(1)),
            ..normal_usage()
        };
        execute_with_usage(&mut env, 2, uncontended);
        let learned = learned_cpu(&mut env);
        assert_eq!(learned, 4_800, "4,000m lifetime mean + 20% headroom");

        // A starved attempt that got 500m instead of its 2,000m reservation must not pull the CPU
        // reservation down, while still retaining cpu_time and teaching its larger memory and disk
        // peaks.
        let starved = AttemptUsage {
            cpu_time: Some(Duration::from_secs(24)),
            wall_time: Duration::from_secs(48),
            cpu_pressure: None,
            io_pressure: None,
            cpu_starved: true,
            peak_memory: Some(Bytes::gib(5)),
            peak_disk: Some(Bytes::gib(3)),
            oom_kills: 0,
        };
        execute_with_usage(&mut env, 3, starved);
        assert_eq!(
            learned_cpu(&mut env),
            learned,
            "starved attempt must not depress learned CPU"
        );
        let starved_key = env
            .attempts
            .lookup_id(&AttemptId::from_random_bytes([3; 16]))
            .expect("executed starved attempt");
        assert_eq!(
            env.attempts.get(starved_key).expect("attempt").cpu_time,
            Some(Duration::from_secs(24)),
            "cpu_time remains recorded on the attempt for observability"
        );
        assert_eq!(env.attempts.take_cpu_starved_samples(), 1);
        assert_eq!(env.attempts.take_cpu_starved_samples(), 0);
        let shaped = env
            .sk
            .lookup(
                &SketchKey::for_attempt(Some("//pkg:target"), Some("Rustc"), "cmd"),
                11,
            )
            .map(|entry| env.sk.shape(&entry, LiveUsage::default()))
            .expect("entry");
        assert!(
            shaped.memory_kb >= 5 * GIB_KB,
            "memory peak from a starved attempt is still learned"
        );
        assert!(
            shaped.disk_kb >= 3 * GIB_KB,
            "disk peak from a starved attempt is still learned"
        );
    }

    #[test]
    fn cold_starved_attempt_leaves_cpu_unlearned() {
        let mut env = setup_env();
        let starved = AttemptUsage {
            cpu_time: Some(Duration::from_secs(1)),
            wall_time: Duration::from_secs(10),
            cpu_pressure: None,
            io_pressure: None,
            cpu_starved: true,
            peak_memory: Some(Bytes::gib(2)),
            peak_disk: Some(Bytes::gib(1)),
            oom_kills: 0,
        };
        execute_with_usage(&mut env, 2, starved);
        let key = SketchKey::for_attempt(Some("//pkg:target"), Some("Rustc"), "cmd");
        let entry = env.sk.lookup(&key, 11).expect("entry from memory/disk");
        let shaped = env.sk.shape(&entry, LiveUsage::default());
        assert_eq!(
            shaped.cpu_count, None,
            "a cold starved attempt must leave CPU unlearned rather than flooring at 25m"
        );
        assert_eq!(env.attempts.take_cpu_starved_samples(), 1);
    }

    #[test]
    fn starved_attempt_still_learns_upward_above_assigned() {
        let mut env = setup_env();
        // execute_with_usage assigns 2,000m. Even with cpu_starved set, a 4,000m lifetime average
        // is above assigned and must still teach upward (4,800m with +20% headroom).
        let upward = AttemptUsage {
            cpu_time: Some(Duration::from_secs(24)),
            wall_time: Duration::from_secs(6),
            cpu_starved: true,
            ..normal_usage()
        };
        execute_with_usage(&mut env, 2, upward);
        assert_eq!(learned_cpu(&mut env), 4_800);
        assert_eq!(env.attempts.take_cpu_starved_samples(), 0);
    }

    #[test]
    fn zero_wall_time_teaches_nothing_and_sub_millisecond_uses_nanos() {
        let mut env = setup_env();
        let zero_wall = AttemptUsage {
            cpu_time: Some(Duration::from_millis(5)),
            wall_time: Duration::ZERO,
            ..normal_usage()
        };
        execute_with_usage(&mut env, 2, zero_wall);
        let key = SketchKey::for_attempt(Some("//pkg:target"), Some("Rustc"), "cmd");
        let shaped = env
            .sk
            .lookup(&key, 11)
            .map(|entry| env.sk.shape(&entry, LiveUsage::default()))
            .expect("entry");
        assert_eq!(shaped.cpu_count, None);

        // 900us CPU in 1ms wall = 900m (+20% headroom = 1,080m); as_millis() would truncate to 0.
        assert_eq!(
            learned_cpu_millicores(Duration::from_micros(900), Duration::from_millis(1)),
            1_080
        );
    }

    #[test]
    fn unmeasured_cpu_teaches_nothing() {
        let mut env = setup_env();
        let measured = AttemptUsage {
            cpu_time: Some(Duration::from_secs(6)),
            wall_time: Duration::from_secs(6),
            ..normal_usage()
        };
        execute_with_usage(&mut env, 2, measured);
        let learned = learned_cpu(&mut env);
        assert_eq!(learned, 1_200, "1000m average plus headroom");

        let unmeasured = AttemptUsage {
            cpu_time: None,
            cpu_starved: false,
            ..measured
        };
        execute_with_usage(&mut env, 3, unmeasured);
        assert_eq!(learned_cpu(&mut env), learned);
    }

    const GIB_KB: u64 = 1024 * 1024;

    fn sample_test_op(env: &mut TestEnv) -> (OperationKey, ActionProfile) {
        let res = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(8),
        };
        admit_test_op(&mut env.ops, &mut env.queue, "operations/op1", 100, res)
    }

    /// Places, dispatches, accepts and executes one attempt of `op`, returning its outcome.
    fn run_attempt(
        env: &mut TestEnv,
        (op, profile): (OperationKey, &ActionProfile),
        (seed, at): (u8, u64),
        usage: AttemptUsage,
        termination: Termination,
    ) -> ExecutedOutcome {
        let aid = start_attempt(env, op, (seed, at));
        execute_attempt(env, (&aid, profile), at + 2, usage, termination)
    }

    /// Places, dispatches and accepts one attempt of `op`, returning its identifier.
    fn start_attempt(env: &mut TestEnv, op: OperationKey, (seed, at): (u8, u64)) -> AttemptId {
        let assigned =
            place_operation(op, &mut env.ops, &mut env.queue, &mut env.workers).expect("place");
        let aid = AttemptId::from_random_bytes([seed; 16]);
        env.attempts
            .dispatch(
                assigned,
                aid.clone(),
                now(at),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("dispatch");
        env.attempts.on_accept(&aid, now(at + 1), &env.ops);
        aid
    }

    /// Reports the started attempt `aid` executed at `at`, returning its outcome.
    fn execute_attempt(
        env: &mut TestEnv,
        (aid, profile): (&AttemptId, &ActionProfile),
        at: u64,
        usage: AttemptUsage,
        termination: Termination,
    ) -> ExecutedOutcome {
        env.attempts.on_executed(
            &ExecutedReport {
                attempt_id: aid,
                now: now(at),
                usage,
                termination,
                side_channel_memory_failure: false,
                profile,
            },
            &env.actions,
            &env.cap,
            &mut env.sk,
            &mut env.ops,
            &mut env.queue,
            &mut env.workers,
        )
    }

    fn history(env: &mut TestEnv) -> Entry {
        let key = SketchKey::for_attempt(Some("//pkg:target"), Some("Rustc"), "cmd");
        env.sk.lookup(&key, 21).expect("entry")
    }

    #[test]
    fn a_retry_raises_its_operations_kill_sample() {
        let mut env = setup_env();
        let (op, profile) = sample_test_op(&mut env);
        // The kill caught the attempt at 5 GiB, past its 4 GiB reservation.
        let oom = AttemptUsage {
            peak_memory: Some(Bytes::gib(5)),
            oom_kills: 1,
            ..normal_usage()
        };
        let killed = run_attempt(&mut env, (op, &profile), (1, 2), oom, Termination::Exited);
        assert!(matches!(killed, ExecutedOutcome::EscalatedRequeue { .. }));
        let entry = history(&mut env);
        assert_eq!(entry.memory_weight(), 1_u64 << 32);
        assert_eq!(entry.max_memory_kb(), 5 * GIB_KB + 1, "a kill proves more");

        // The retry ran under the escalated 8 GiB reservation and finished using 6 GiB.
        let usage = AttemptUsage {
            peak_memory: Some(Bytes::gib(6)),
            ..normal_usage()
        };
        let exited = run_attempt(
            &mut env,
            (op, &profile),
            (2, 10),
            usage,
            Termination::Exited,
        );
        assert!(matches!(exited, ExecutedOutcome::AwaitingCompletion { .. }));
        let entry = history(&mut env);
        assert_eq!(
            entry.memory_weight(),
            1_u64 << 32,
            "the operation still contributes one sample"
        );
        assert_eq!(entry.max_memory_kb(), 6 * GIB_KB);
    }

    #[test]
    fn a_victim_killed_within_its_reservation_teaches_nothing() {
        let mut env = setup_env();
        // Another operation of the family exited at 3 GiB.
        let key = SketchKey::for_attempt(Some("//pkg:target"), Some("Rustc"), "cmd");
        env.sk.observe(
            key,
            &Observation {
                peak_memory_kb: 3 * GIB_KB,
                now_s: 1,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );
        let before = history(&mut env);
        // Pressure chose this attempt at 2 GiB, inside its 4 GiB reservation.
        let (op, profile) = sample_test_op(&mut env);
        let usage = AttemptUsage {
            peak_memory: Some(Bytes::gib(2)),
            ..normal_usage()
        };
        let _ = run_attempt(
            &mut env,
            (op, &profile),
            (1, 2),
            usage,
            Termination::Killed(KillCause::MemoryPressure),
        );
        let after = history(&mut env);
        assert_eq!(
            after.memory_weight(),
            before.memory_weight(),
            "a truncated peak inside the reservation is not demand: it could only lower the estimate"
        );
        assert_eq!(
            after.max_memory_kb(),
            3 * GIB_KB,
            "nor is the 4 GiB reservation it was killed under"
        );
        assert_eq!(
            env.sk.shape(&after, LiveUsage::default()).memory_kb,
            env.sk.shape(&before, LiveUsage::default()).memory_kb
        );
    }

    #[test]
    fn a_kill_is_judged_against_the_reservation_its_attempt_was_assigned() {
        let mut env = setup_env();
        let (op, profile) = sample_test_op(&mut env);
        let aid = start_attempt(&mut env, op, (1, 2));
        // The working set plateaued at 6 GiB, past the 4 GiB assigned, and the ledger followed.
        let plateau = AttemptUsageUpdate {
            attempt_id: aid.clone(),
            cpu_millicores: 0,
            memory: Bytes::gib(6),
        };
        let key = SketchKey::for_attempt(Some("//pkg:target"), Some("Rustc"), "cmd");
        assert_eq!(
            env.attempts
                .ratchet_inflight(env.worker, &plateau, &mut env.workers, Some(&key)),
            Some(key.clone()),
            "the plateau raises the key's live bound"
        );
        let attempt = env.attempts.lookup_id(&aid).expect("attempt");
        assert_eq!(
            env.attempts
                .get(attempt)
                .expect("attempt")
                .reservation
                .memory,
            Bytes::gib(6),
            "and the ledger reservation"
        );
        // Pressure then killed it at that same plateau.
        let usage = AttemptUsage {
            peak_memory: Some(Bytes::gib(6)),
            ..normal_usage()
        };
        let _ = execute_attempt(
            &mut env,
            (&aid, &profile),
            4,
            usage,
            Termination::Killed(KillCause::MemoryPressure),
        );
        let entry = env.sk.lookup(&key, 21).unwrap_or_default();
        assert_eq!(
            entry.memory_weight(),
            1_u64 << 32,
            "a kill past the assigned 4 GiB proves demand, whatever the ledger grew to"
        );
        assert_eq!(entry.max_memory_kb(), 6 * GIB_KB + 1);
    }

    #[test]
    fn an_escalation_multiplies_the_reservation_the_attempt_held_when_it_was_killed() {
        let mut env = setup_env();
        let (op, profile) = sample_test_op(&mut env);
        let aid = start_attempt(&mut env, op, (1, 2));
        // A keepalive reported a 5 GiB working set past the 4 GiB assigned, and the ledger followed.
        let key = SketchKey::for_attempt(Some("//pkg:target"), Some("Rustc"), "cmd");
        let reported = AttemptUsageUpdate {
            attempt_id: aid.clone(),
            cpu_millicores: 0,
            memory: Bytes::gib(5),
        };
        env.attempts
            .ratchet_inflight(env.worker, &reported, &mut env.workers, Some(&key));
        // The kill that followed measured the same 5 GiB.
        let usage = AttemptUsage {
            peak_memory: Some(Bytes::gib(5)),
            ..normal_usage()
        };
        let outcome = execute_attempt(
            &mut env,
            (&aid, &profile),
            4,
            usage,
            Termination::Killed(KillCause::MemoryPressure),
        );
        // The default multiplier doubles what the attempt held, 5 GiB, not what it was assigned,
        // 4 GiB; the 5 GiB peak with its 20% headroom is only 6 GiB.
        assert!(
            matches!(
                outcome,
                ExecutedOutcome::EscalatedRequeue { next_reservation, .. }
                    if next_reservation.memory == Bytes::gib(10)
            ),
            "{outcome:?}"
        );
    }

    /// One running attempt as the oracle sees it: its worker, the key it reports against and
    /// what it reported.
    struct Reported {
        aid: AttemptId,
        profile: ActionProfile,
        worker: WorkerKey,
        key: usize,
        usage: LiveUsage,
    }

    /// Drives a deterministic xorshift64 sequence of attempt events and keeps the oracle: the
    /// running attempts and their reports, independent of the index under test.
    struct LiveOracle {
        env: TestEnv,
        workers: [WorkerKey; 2],
        keys: [SketchKey; 3],
        state: u64,
        running: Vec<Reported>,
        /// Attempts ended by `Executed` and by the loss of their worker.
        ended: [u32; 2],
    }

    impl LiveOracle {
        fn new() -> Self {
            let mut env = setup_env();
            let workers = [env.worker, register_worker(&mut env.workers, "i-2", 3)];
            Self {
                env,
                workers,
                keys: ["//pkg:a", "//pkg:b", "//pkg:c"]
                    .map(|target| SketchKey::for_attempt(Some(target), Some("Rustc"), "")),
                state: 0x9e37_79b9_7f4a_7c15,
                running: Vec::new(),
                ended: [0; 2],
            }
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.state ^= self.state << 13;
            self.state ^= self.state >> 7;
            self.state ^= self.state << 17;
            self.state % bound
        }

        fn pick(&mut self, len: usize) -> usize {
            let len = u64::try_from(len).expect("len");
            usize::try_from(self.below(len)).expect("index")
        }

        fn start(&mut self, step: u64, at: u64) {
            let name = format!("operations/oracle-{step}");
            let reservation = ActionResources {
                cpu_millicores: 100,
                memory: Bytes::mib(256),
                disk: Bytes::mib(1),
            };
            let env = &mut self.env;
            let (op, profile) =
                admit_test_op(&mut env.ops, &mut env.queue, &name, 100, reservation);
            let Some(assigned) =
                place_operation(op, &mut env.ops, &mut env.queue, &mut env.workers)
            else {
                return;
            };
            let worker = assigned.worker;
            let mut id = [0_u8; 16];
            id[..8].copy_from_slice(&step.to_le_bytes());
            let aid = AttemptId::from_random_bytes(id);
            env.attempts
                .dispatch(
                    assigned,
                    aid.clone(),
                    now(at),
                    Duration::from_secs(10),
                    Duration::from_mins(10),
                )
                .expect("dispatch");
            env.attempts.on_accept(&aid, now(at + 1), &env.ops);
            let key = self.pick(3);
            self.running.push(Reported {
                aid,
                profile,
                worker,
                key,
                usage: LiveUsage::default(),
            });
        }

        fn report(&mut self) {
            let index = self.pick(self.running.len());
            // Few distinct values, so attempts often tie on a key.
            let cpu_millicores = self.below(4) * 1_000;
            let memory = Bytes::mib(self.below(5) * 64);
            let reported = &mut self.running[index];
            let update = AttemptUsageUpdate {
                attempt_id: reported.aid.clone(),
                cpu_millicores,
                memory,
            };
            let _ = self.env.attempts.ratchet_inflight(
                reported.worker,
                &update,
                &mut self.env.workers,
                Some(&self.keys[reported.key]),
            );
            if cpu_millicores > 0 {
                reported.usage.cpu_millicores = cpu_millicores;
            }
            reported.usage.memory_kb = reported.usage.memory_kb.max(memory.get().div_ceil(1024));
        }

        fn execute(&mut self, at: u64) {
            let index = self.pick(self.running.len());
            let reported = self.running.swap_remove(index);
            let termination = if self.below(2) == 0 {
                Termination::Exited
            } else {
                Termination::Killed(KillCause::MemoryPressure)
            };
            let _ = execute_attempt(
                &mut self.env,
                (&reported.aid, &reported.profile),
                at,
                normal_usage(),
                termination,
            );
            self.ended[0] += 1;
        }

        fn lose_worker(&mut self, step: u64, at: u64) {
            let slot = self.pick(2);
            let worker = self.workers[slot];
            let env = &mut self.env;
            let _ = env.attempts.on_worker_lost(
                worker,
                NonZeroU32::new(1_000).expect("retries"),
                now(at),
                &mut env.ops,
                &mut env.queue,
            );
            let before = self.running.len();
            self.running.retain(|reported| reported.worker != worker);
            self.ended[1] += u32::try_from(before - self.running.len()).expect("count");
            // A replacement worker joins with an empty ledger, as after a real loss.
            let _ = env.workers.disconnect(worker);
            let seed = u8::try_from(step % 200).expect("seed") + 10;
            self.workers[slot] = register_worker(&mut env.workers, &format!("i-{step}"), seed);
        }

        /// Asserts that the index holds, for every key, the brute-force maximum of each
        /// dimension over the oracle's running attempts.
        fn check(&self, step: u64) {
            for (index, key) in self.keys.iter().enumerate() {
                let mut expected = LiveUsage::default();
                for reported in self.running.iter().filter(|reported| reported.key == index) {
                    expected.cpu_millicores =
                        expected.cpu_millicores.max(reported.usage.cpu_millicores);
                    expected.memory_kb = expected.memory_kb.max(reported.usage.memory_kb);
                }
                assert_eq!(
                    self.env.attempts.live_usage(key),
                    expected,
                    "{key:?} at step {step}"
                );
            }
        }
    }

    #[test]
    fn the_live_index_agrees_with_the_max_over_running_attempts() {
        let mut oracle = LiveOracle::new();
        for step in 0..2_000_u64 {
            let at = 10 + step * 4;
            match (oracle.below(10), oracle.running.is_empty()) {
                (0..=2, _) => oracle.start(step, at),
                (3..=6, false) => oracle.report(),
                (7, false) => oracle.execute(at + 2),
                (8, false) => oracle.lose_worker(step, at + 2),
                _ => {}
            }
            oracle.check(step);
        }
        assert!(
            oracle.ended.iter().all(|&count| count > 20),
            "the sequence ends attempts both ways: {:?}",
            oracle.ended
        );
    }

    #[test]
    fn stopped_attempts_teach_nothing() {
        for termination in [Termination::Cancelled, Termination::DeadlineExceeded] {
            let mut env = setup_env();
            let (op, profile) = sample_test_op(&mut env);
            let _ = run_attempt(
                &mut env,
                (op, &profile),
                (1, 2),
                normal_usage(),
                termination,
            );
            let entry = history(&mut env);
            assert_eq!(entry.memory_weight(), 0, "{termination:?}");
            assert_eq!(entry.max_disk_kb(), 0, "{termination:?}");
            assert_eq!(
                entry.max_cpu_millicores(),
                0,
                "{termination:?} teaches no CPU"
            );
        }
    }

    #[test]
    fn oom_escalation_requeues_while_old_attempt_holds_disk_until_completed() {
        let cat = catalog();
        let cap = CapacityCatalog::new(cat.clone(), Percent::from_percent(90));
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let w1 = register_worker(&mut workers, "i-1", 1);
        let w2 = register_worker(&mut workers, "i-2", 2);
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let mut attempts = Attempts::new();
        let mut sk = sketch();
        let actions = ActionsConfig::default();
        let (mut durations, mut rates) = estimators();

        let res = ActionResources {
            cpu_millicores: 2_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(2),
        };
        let (op, profile) = admit_test_op(&mut ops, &mut queue, "operations/oom", 100, res);
        let a1_assign = place_operation(op, &mut ops, &mut queue, &mut workers).expect("p1");
        let w_first = a1_assign.worker;
        let aid1 = AttemptId::from_random_bytes([10; 16]);
        attempts
            .dispatch(
                a1_assign,
                aid1.clone(),
                now(1),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("d1");
        attempts.on_accept(&aid1, now(2), &ops);

        // OOM kill on Executed triggers escalation to 8 GiB and requeues op immediately while w_first
        // still holds disk until aid1 reports Completed.
        let exec1 = attempts.on_executed(
            &ExecutedReport {
                attempt_id: &aid1,
                now: now(5),
                usage: AttemptUsage {
                    cpu_pressure: None,
                    io_pressure: None,
                    cpu_starved: false,
                    peak_memory: Some(Bytes::gib(4)),
                    peak_disk: None,
                    cpu_time: Some(Duration::from_secs(2)),
                    wall_time: Duration::from_secs(2),
                    oom_kills: 1,
                },
                termination: Termination::Exited,
                side_channel_memory_failure: false,
                profile: &profile,
            },
            &actions,
            &cap,
            &mut sk,
            &mut ops,
            &mut queue,
            &mut workers,
        );
        assert!(matches!(
            exec1,
            ExecutedOutcome::EscalatedRequeue {
                cause: KillCause::Oom,
                next_reservation,
                ..
            } if next_reservation.memory == Bytes::gib(8)
        ));
        assert_eq!(ops.get(op).expect("op").stage, OperationStage::Queued);
        assert_eq!(ops.get(op).expect("op").retry_counts.memory_steps, 1);

        // Dispatch attempt 2 before attempt 1 finishes Completed!
        let a2_assign = place_operation(op, &mut ops, &mut queue, &mut workers).expect("p2");
        let aid2 = AttemptId::from_random_bytes([11; 16]);
        attempts
            .dispatch(
                a2_assign,
                aid2.clone(),
                now(6),
                Duration::from_secs(10),
                Duration::from_mins(10),
            )
            .expect("d2");

        // Old attempt aid1 finally completes: releases disk on w_first, does NOT complete `op`.
        let failure = test_failure(WorkerFailureCode::DiskShortage, "killed");
        let c1 = attempts.on_completed(
            CompletedReport {
                attempt_id: &aid1,
                now: now(7),
                status: CompletionStatus::Failed(failure),
                profile: &profile,
                execution_timestamps: None,
            },
            &actions,
            &cap,
            &mut ops,
            &mut queue,
            &mut workers,
            &mut durations,
            &mut rates,
        );
        assert!(matches!(c1, CompletedOutcome::ReleasedDiskOnly { .. }));
        assert_eq!(ops.get(op).expect("op").stage, OperationStage::Running);
        assert_eq!(attempts.completed_count(), 0);
        assert_ne!(w1, w2);
        let _ = w_first;
    }

    #[test]
    fn worker_loss_requeues_with_promoted_priority_until_exhausted() {
        let cat = catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let mut attempts = Attempts::new();

        let res = ActionResources {
            cpu_millicores: 1_000,
            memory: Bytes::gib(2),
            disk: Bytes::gib(1),
        };
        let (op, _) = admit_test_op(&mut ops, &mut queue, "operations/loss", 10, res);
        let max_losses = NonZeroU32::new(2).expect("2");

        for round in 0..3_u8 {
            let w = register_worker(&mut workers, &format!("i-{round}"), round + 1);
            let assign = place_operation(op, &mut ops, &mut queue, &mut workers).expect("place");
            let aid = AttemptId::from_random_bytes([round + 20; 16]);
            attempts
                .dispatch(
                    assign,
                    aid.clone(),
                    now(u64::from(round) + 1),
                    Duration::from_secs(10),
                    Duration::from_mins(10),
                )
                .expect("dispatch");

            if round == 0 {
                // Promote operation priority while Running; worker loss must requeue with the
                // promoted priority and original seq.
                let dup = ops.admit(
                    NewOperation {
                        name: OperationName::try_new("operations/loss-dup").expect("dup"),
                        action_digest: Digest::from_bytes(b"operations/loss"),
                        platform_key: canonical_platform_key([("ISA", "x86-64")]),
                        skip_cache_lookup: false,
                        do_not_cache: false,
                        source: None,
                        build: None,
                        target: None,
                        mnemonic: None,
                        candidates: gang_types::FleetSet::try_from_indices([0]).expect("c"),
                        environment: "host:test".parse().expect("identity"),
                        priority: 200,
                        has_explicit_cpu_floor: false,
                        reservation: res,
                        expected_cpu_millicores: res.cpu_millicores,
                        learned_reservation: None,
                        initial_watchers: 1,
                    },
                    now(2),
                    &mut queue,
                );
                assert!(matches!(
                    dup,
                    AdmitOutcome::Deduplicated {
                        promoted: true,
                        cpu_weight: CpuWeight::GATE,
                        ..
                    }
                ));
            }

            workers.disconnect(w);
            let lost_at = now(u64::from(round) + 3);
            let loss = attempts.on_worker_lost(w, max_losses, lost_at, &mut ops, &mut queue);
            if round < 2 {
                assert_eq!(loss.requeued, vec![op]);
                assert!(loss.failed.is_empty());
                assert_eq!(ops.get(op).expect("op").stage, OperationStage::Queued);
                assert_eq!(ops.get(op).expect("op").priority, 200);
                assert_eq!(ops.get(op).expect("op").cpu_weight, CpuWeight::GATE);
            } else {
                assert!(loss.requeued.is_empty());
                assert!(matches!(
                    loss.failed.as_slice(),
                    [PublishEvent::Failed {
                        failure: TerminalFailure::WorkerLossExhausted { losses: 2, .. },
                        ..
                    }]
                ));
                assert_eq!(ops.get(op).expect("op").stage, OperationStage::Completed);
            }
        }
    }

    #[test]
    fn coresident_attempts_tracks_peak_concurrent_running_attempts_on_same_worker() {
        let cat = catalog();
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("registry");
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let mut attempts = Attempts::new();

        let worker_a = register_worker(&mut workers, "i-co-a", 1);
        let worker_b = register_worker(&mut workers, "i-co-b", 2);
        let res = ActionResources {
            cpu_millicores: 1_000,
            memory: Bytes::gib(1),
            disk: Bytes::gib(1),
        };
        let (op1, _) = admit_test_op(&mut ops, &mut queue, "operations/co-1", 100, res);
        let (op2, _) = admit_test_op(&mut ops, &mut queue, "operations/co-2", 100, res);
        let (op3, _) = admit_test_op(&mut ops, &mut queue, "operations/co-3", 100, res);
        let (op_declined, _) = admit_test_op(&mut ops, &mut queue, "operations/co-dec", 100, res);

        let assign_on = |op, worker, seq| PlacedAssignment {
            operation: op,
            worker,
            reservation: res,
            priority: 100,
            cpu_weight: CpuWeight::INTERACTIVE,
            guaranteed: true,
            assign_seq: seq,
            queued_at: now(1),
            backfill: None,
            segment: crate::placement::ScanSegment::Head,
            backfill_head_timing: None,
        };
        let aid1 = AttemptId::from_random_bytes([41; 16]);
        let aid2 = AttemptId::from_random_bytes([42; 16]);
        let aid3 = AttemptId::from_random_bytes([43; 16]);
        let aid_dec = AttemptId::from_random_bytes([44; 16]);

        let k1 = attempts
            .dispatch(
                assign_on(op1, worker_a, 1),
                aid1.clone(),
                now(1),
                Duration::from_secs(10),
                Duration::from_mins(5),
            )
            .expect("dispatch 1");
        let k2 = attempts
            .dispatch(
                assign_on(op2, worker_a, 2),
                aid2.clone(),
                now(2),
                Duration::from_secs(10),
                Duration::from_mins(5),
            )
            .expect("dispatch 2");
        let k3 = attempts
            .dispatch(
                assign_on(op3, worker_b, 1),
                aid3.clone(),
                now(2),
                Duration::from_secs(10),
                Duration::from_mins(5),
            )
            .expect("dispatch 3");
        let k_dec = attempts
            .dispatch(
                assign_on(op_declined, worker_a, 3),
                aid_dec.clone(),
                now(2),
                Duration::from_secs(10),
                Duration::from_mins(5),
            )
            .expect("dispatch declined");

        // Before Accept, none have run.
        assert_eq!(attempts.get(k1).expect("k1").coresident_attempts(), None);
        assert_eq!(
            attempts.get(k_dec).expect("k_dec").coresident_attempts(),
            None
        );

        // Accept k1 alone on worker_a -> 0 co-residents.
        let _ = attempts.on_accept(&aid1, now(3), &ops);
        assert_eq!(attempts.get(k1).expect("k1").coresident_attempts(), Some(0));

        // Accept k3 on worker_b -> does not affect worker_a.
        let _ = attempts.on_accept(&aid3, now(4), &ops);
        assert_eq!(attempts.get(k3).expect("k3").coresident_attempts(), Some(0));
        assert_eq!(attempts.get(k1).expect("k1").coresident_attempts(), Some(0));

        // Accept k2 on worker_a while k1 is Running -> both observe 1 co-resident.
        let _ = attempts.on_accept(&aid2, now(5), &ops);
        assert_eq!(attempts.get(k1).expect("k1").coresident_attempts(), Some(1));
        assert_eq!(attempts.get(k2).expect("k2").coresident_attempts(), Some(1));
        // Declined attempt was never accepted -> stays None.
        assert_eq!(
            attempts.get(k_dec).expect("k_dec").coresident_attempts(),
            None
        );
    }

    #[test]
    fn escalation_onto_smaller_cpu_fleet_clamps_expected_cpu_and_places() {
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(2).expect("queue");
        let initial = ActionResources {
            cpu_millicores: 8_000,
            memory: Bytes::gib(4),
            disk: Bytes::gib(1),
        };
        let (op_key, _) = admit_test_op(&mut ops, &mut queue, "operations/esc", 100, initial);
        let escalated = ActionResources {
            cpu_millicores: 4_000,
            memory: Bytes::gib(16),
            disk: Bytes::gib(1),
        };
        let result = apply_escalation(
            op_key,
            EscalationDecision::Retry {
                next_reservation: escalated,
                resource: KillResource::Memory,
                target_fleet: 1,
            },
            now(2),
            &mut ops,
            &mut queue,
        );
        assert_eq!(result, Ok(escalated));
        let op = ops.get(op_key).expect("op");
        assert_eq!(op.reservation.cpu_millicores, 4_000);
        assert!(op.expected_cpu_millicores <= op.reservation.cpu_millicores);
        assert_eq!(op.expected_cpu_millicores, 4_000);

        let cat = FleetCatalog::try_new(vec![
            FleetProperties::new(
                &FleetName::try_new("big-cpu").expect("fleet"),
                Isa::X86_64,
                &"bwrap",
                &"host:test".parse().expect("env"),
                Resources {
                    vcpus: 8,
                    memory: Bytes::gib(8),
                    disk: Bytes::gib(50),
                },
                &FleetActionPolicy::default(),
                std::iter::empty(),
            ),
            FleetProperties::new(
                &FleetName::try_new("small-cpu").expect("fleet"),
                Isa::X86_64,
                &"bwrap",
                &"host:test".parse().expect("env"),
                Resources {
                    vcpus: 4,
                    memory: Bytes::gib(32),
                    disk: Bytes::gib(50),
                },
                &FleetActionPolicy::default(),
                std::iter::empty(),
            ),
        ])
        .expect("catalog");
        let mut workers = WorkerRegistry::from_catalog(&cat).expect("workers");
        let _worker = workers
            .register(
                now(1),
                "0.4.18",
                false,
                WorkerRegistration {
                    effective_max_inflight: None,
                    instance: Arc::new(InstanceId::try_new("i-small-cpu").expect("instance")),
                    instance_type: None,
                    fleet: FleetName::try_new("small-cpu").expect("fleet"),
                    gang_version: "0.4.18".to_owned(),
                    properties: BTreeMap::new(),
                    capacity: ActionResources {
                        cpu_millicores: 4_000,
                        memory: Bytes::gib(32),
                        disk: Bytes::gib(50),
                    },
                    ceilings: ActionResources {
                        cpu_millicores: 4_000,
                        memory: Bytes::gib(32),
                        disk: Bytes::gib(50),
                    },
                    max_inflight: None,
                    single_use: false,
                    environment: Some("host:test".parse().expect("identity")),
                    uuid_bytes: [9; 16],
                },
            )
            .expect("register");
        ops.set_candidates(
            op_key,
            gang_types::FleetSet::try_from_indices([1]).expect("set"),
            &mut queue,
        );
        let placed = crate::placement::place_operation(op_key, &mut ops, &mut queue, &mut workers);
        assert!(placed.is_some());
    }
}
