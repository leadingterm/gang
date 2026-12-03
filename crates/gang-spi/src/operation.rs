//! Redacted attribution for a scheduler operation and its recent attempts.

use std::collections::VecDeque;

use gang_clock::Timestamp;
use gang_types::{AttemptId, BuildId, Digest, Mnemonic, OperationName, TargetLabel, WorkerId};

use crate::ExecutionTimes;

/// A live or retained terminal operation, without command, paths, outputs or failure messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationAttribution {
    /// The exact name used by `Execute` and `WaitExecution`.
    pub name: OperationName,
    /// The action's digest.
    pub action_digest: Digest,
    /// The first submitter's build identifier, if known.
    pub build: Option<BuildId>,
    /// The action target, if supplied by the first submitter.
    pub target: Option<TargetLabel>,
    /// The action mnemonic, if supplied by the first submitter.
    pub mnemonic: Option<Mnemonic>,
    /// When the first submitter queued the operation.
    pub queued_at: Timestamp,
    /// When the operation became terminal, if it finished.
    pub completed_at: Option<Timestamp>,
    /// Bounded recent finished attempts, oldest to newest.
    pub attempts: VecDeque<AttemptAttribution>,
    /// Count of earlier finished attempts displaced by the attempt limit.
    pub discarded_attempts: u64,
}

/// A finished worker attempt with measured phases and a redacted outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptAttribution {
    /// The unique attempt id.
    pub id: AttemptId,
    /// The worker that received the assignment.
    pub worker: WorkerId,
    /// When the assignment was issued.
    pub dispatched_at: Timestamp,
    /// When the worker acknowledged the assignment, if observed.
    pub accepted_at: Option<Timestamp>,
    /// When the controller observed the attempt finish.
    pub finished_at: Timestamp,
    /// Measured phase intervals; unknown endpoints leave the phase absent.
    pub times: ExecutionTimes,
    /// Redacted attempt outcome.
    pub outcome: AttemptOutcome,
    /// Worker-reported input hydration counts, when present.
    pub input_fetch: Option<InputHydration>,
}

/// The finish classification that can be published without worker error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptOutcome {
    /// The action process reported an exit code and completed its upload.
    ExitCode(i32),
    /// Execution or an attempt timed out.
    Deadline,
    /// The controller or worker cancelled the attempt.
    Cancelled,
    /// A resource kill prevented the attempt from completing.
    ResourceLimit,
    /// Infrastructure failure with a canonical gRPC code.
    Infrastructure(i32),
    /// The controller lost contact with the worker.
    WorkerLost,
    /// The worker did not acknowledge the assignment in time.
    AckTimeout,
}

/// The remote source from which inputs were hydrated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputSource {
    /// The worker did not report a recognized source.
    Unknown,
    /// The worker read directly from the slow store.
    Direct,
    /// The worker read via the controller cache service.
    Controller,
}

/// Fixed-size measurements of attempt input hydration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputHydration {
    /// Time spent staging inputs in milliseconds.
    pub elapsed_millis: u64,
    /// Number of fast-cache blob reads.
    pub local_blobs: u64,
    /// Logical bytes read from the fast cache.
    pub local_bytes: u64,
    /// Number of remote reads.
    pub remote_blobs: u64,
    /// Logical bytes read remotely.
    pub remote_bytes: u64,
    /// Source used for the remote reads.
    pub source: InputSource,
}
