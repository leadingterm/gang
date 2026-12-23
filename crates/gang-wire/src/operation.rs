//! Public operation timing and attempt attribution.

use gang_clock::Timestamp;
use serde::{Deserialize, Serialize};

/// Sanitized attribution for a live or retained operation.
#[derive(gang_macros::Known, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperationAttribution {
    /// Canonical resource name, `operations/{operation}/attribution`.
    pub name: String,
    /// Action digest as `<hash>/<size>`.
    pub action_digest: String,
    /// The first submitter's build resource name, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub build: Option<String>,
    /// The first submitter's target label, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// The first submitter's action mnemonic, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mnemonic: Option<String>,
    /// When the operation was queued.
    #[serde(with = "crate::time")]
    pub queued_at: Timestamp,
    /// When the operation became terminal, absent while live.
    #[serde(
        default,
        with = "crate::time::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub completed_at: Option<Timestamp>,
    /// Finished attempts still retained, oldest first.
    pub attempts: Vec<OperationAttempt>,
    /// Earlier attempts dropped by the per-operation attempt limit.
    pub discarded_attempts: u64,
}

impl crate::Named for OperationAttribution {
    fn name(&self) -> &str {
        &self.name
    }
}

/// Redacted diagnostics for one finished attempt.
#[derive(gang_macros::Known, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperationAttempt {
    /// Attempt identifier for correlation with worker logs.
    pub id: String,
    /// Worker resource name, `workers/{worker}`.
    pub worker: String,
    /// When the controller issued the assignment.
    #[serde(with = "crate::time")]
    pub dispatched_at: Timestamp,
    /// When the controller observed the worker accept the assignment.
    #[serde(
        default,
        with = "crate::time::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub accepted_at: Option<Timestamp>,
    /// When the controller first observed the attempt finish.
    #[serde(with = "crate::time")]
    pub finished_at: Timestamp,
    /// Per-phase timing; absent phases were not measured.
    pub phases: OperationPhases,
    /// Exit code or redacted failure classification.
    pub outcome: OperationOutcome,
    /// Input hydration measurements, when available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_fetch: Option<StagingTelemetry>,
}

/// The durations observed during an attempt, in whole milliseconds.
#[derive(gang_macros::Known, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperationPhases {
    /// Time in the scheduler queue before dispatch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_millis: Option<u64>,
    /// Time staging action inputs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_fetch_millis: Option<u64>,
    /// Time running the action process.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub executing_millis: Option<u64>,
    /// Time from process exit until receipt of the completion.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_upload_millis: Option<u64>,
}

/// Safe outcome data, without a worker message or output contents.
#[derive(gang_macros::Known, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum OperationOutcome {
    /// The action process exited and completed upload.
    ExitCode {
        /// Exit code from the process.
        code: i32,
    },
    /// The execution or attempt deadline elapsed.
    Deadline,
    /// The attempt was cancelled.
    Cancelled,
    /// A resource kill ended the attempt.
    ResourceLimit,
    /// Infrastructure failure.
    Infrastructure {
        /// Canonical gRPC status code.
        code: i32,
    },
    /// The worker disconnected or stopped responding.
    WorkerLost,
    /// The worker did not acknowledge the assignment in time.
    AckTimeout,
}

/// Worker input hydration counts, excluding paths and request content.
#[derive(gang_macros::Known, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StagingTelemetry {
    /// Number of local-cache blob reads.
    pub local_blobs: u64,
    /// Logical bytes read from the local cache.
    pub local_bytes: u64,
    /// Number of remote reads.
    pub remote_blobs: u64,
    /// Logical bytes read remotely.
    pub remote_bytes: u64,
    /// Number of blobs the controller served from its small-blob cache instead of the worker
    /// reading the store directly; not counted in `remote_blobs`. Absent from older controllers.
    #[serde(default)]
    pub relayed_blobs: u64,
    /// Logical bytes of the relayed blobs.
    #[serde(default)]
    pub relayed_bytes: u64,
    /// How the worker reached the remote cache.
    pub source: StagingSource,
}

/// How a worker obtained remotely hydrated inputs.
#[derive(gang_macros::Known, Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StagingSource {
    /// No recognized source was reported.
    Unknown,
    /// Direct access to the slow store.
    Direct,
    /// Access via the controller.
    Controller,
}
