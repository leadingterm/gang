//! Single-owner controller actor shell, 3-lane biased inbox, and synchronous effect executor
//! (`§5.10`, `§6.1`, `§8.2`).
//!
//! Owns [`Scheduler`] exclusively on one Tokio task with zero locks. Every iteration drains work
//! in strict priority order:
//! 1. Due monotonic timers (`gang_clock::Clock::sleep_until`),
//! 2. `control_rx` (drained completely),
//! 3. `worker_rx` (up to `scheduler_batch`),
//! 4. `client_rx` (up to `scheduler_batch`).
//!
//! All outbound worker directives use non-blocking `try_send`; a full or closed worker outbound
//! channel evicts that worker via [`Scheduler::on_worker_lost`] rather than blocking the actor.
//! Client operation watchers use lag-safe `tokio::sync::watch` channels so slow clients never
//! stall scheduling.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes as RawBytes;
use gang_clock::{Clock, Tick, Timestamp};
use gang_config::{MetricsInterval, ServerConfig};
use gang_reapi::build::bazel::remote::execution::v2::ActionResult;
use gang_reapi::google::rpc::Code as RpcCode;
use gang_reapi::leadingterm::gang::worker::v1 as proto;
use gang_reapi::leadingterm::gang::worker::v1::controller_message::Kind as ControllerKind;
use gang_scheduler::{
    Admission, AdmissionError, AdmissionRequest, AdmitError, Census, CompletedObservation,
    CompletionStatus, CordonError, Effect, Effects, ExecuteError, GateAudit, HandOffError, Now,
    OperationKey, OperationUpdate, RegisterError, RehomeReason, RequeueCause, ScanSegment,
    Scheduler, SketchError, WorkerCompleted, WorkerEvent, WorkerKey, WorkerRegistration,
};
use gang_spi::{
    ActionsView, AttemptAttribution, AttemptOutcome, ControllerDrain, Executed as ObservedExecuted,
    ExecutionTimes, Fence, InputHydration, KillReason, LearnedChange, LearnedHistory, LeaseEpoch,
    ListingLimits, Observation, ObservationSink, OperationAttribution, Origin, Phase, PortError,
    QueueEnd, Queued, RecordVersion, Rejection, ReplacementReason, SchedulerSnapshot,
    WorkerEvacuation, WorkerRetirementApproval,
};
use gang_types::{
    ActionResources, AttemptId, BuildId, Bytes, CpuWeight, Digest, Ec2InstanceArn, FleetProperties,
    Identity, InstanceId, NonZeroDuration, OperationId, OperationName, WorkerId,
};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge, Histogram};
use tokio::sync::{mpsc, oneshot, watch};

use crate::capacity_mismatch::CapacityMismatchGauge;
use crate::controller::LearnedSlot;
use crate::handoff::HandOff;
use crate::operation_log::{FleetNames, Subject, invocation, operation_line};
use crate::pending_gauges::PendingGauges;
use crate::queue_metrics::{QueueMetrics, SAMPLE_INTERVAL};
use crate::reapi_execution::terminal_failure_code;
use crate::retention::RetainedOperations;
use crate::worker_service::worker_failure_rpc_code;

/// Default bounded capacity of each actor inbox (`control_rx`, `worker_rx`, `client_rx`).
pub const DEFAULT_SCHEDULER_QUEUE_DEPTH: NonZeroUsize =
    NonZeroUsize::new(4096).expect("4096 is non-zero");

/// Default worker/client messages processed per actor wake iteration.
pub const DEFAULT_SCHEDULER_BATCH: NonZeroUsize = NonZeroUsize::new(64).expect("64 is non-zero");

/// Default per-worker outbound channel capacity.
pub const DEFAULT_WORKER_OUTBOUND_DEPTH: NonZeroUsize =
    NonZeroUsize::new(256).expect("256 is non-zero");

/// Default maximum combined `Action` + `Command` bytes inlined in `worker.v1::Assign` (`§8.2`).
pub const DEFAULT_ASSIGN_INLINE_MAX: Bytes = Bytes::kib(64);

/// Runtime tuning parameters for the single-owner controller actor (`§5.10`, `§8.2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActorConfig {
    /// Bounded capacity of each actor inbox (`control_rx`, `worker_rx`, `client_rx`).
    pub scheduler_queue_depth: NonZeroUsize,
    /// Maximum messages drained from `worker_rx` or `client_rx` per wake iteration.
    pub scheduler_batch: NonZeroUsize,
    /// Bounded capacity of each connected worker's outbound channel.
    pub worker_outbound_depth: NonZeroUsize,
    /// Maximum combined `Action` + `Command` bytes inlined in `Assign`.
    pub assign_inline_max: Bytes,
}

impl Default for ActorConfig {
    fn default() -> Self {
        Self {
            scheduler_queue_depth: DEFAULT_SCHEDULER_QUEUE_DEPTH,
            scheduler_batch: DEFAULT_SCHEDULER_BATCH,
            worker_outbound_depth: DEFAULT_WORKER_OUTBOUND_DEPTH,
            assign_inline_max: DEFAULT_ASSIGN_INLINE_MAX,
        }
    }
}

impl ActorConfig {
    /// Derives [`ActorConfig`] from the server's parsed `[server]` configuration.
    #[must_use]
    pub const fn from_server_config(server: &ServerConfig) -> Self {
        Self {
            scheduler_queue_depth: server.scheduler_queue_depth,
            scheduler_batch: server.scheduler_batch,
            worker_outbound_depth: server.worker_outbound_depth,
            assign_inline_max: server.assign_inline_max,
        }
    }
}

type ExistenceInvalidator = dyn Fn(&[gang_types::Digest]) + Send + Sync;

/// Shell collaborators wired into a running controller actor.
#[derive(Clone)]
pub struct ControllerRuntime {
    /// Optional build observation sink for completed attempts (`Effect::RecordObservation`).
    pub observations: Option<ObservationSink>,
    /// Optional cooperative handoff coordinator (`handoff.rs`).
    pub(crate) handoff: Option<HandOff>,
    /// Optional acquisition timeout bounding control-plane enqueueing (`§5.10`).
    pub control_acquire_timeout: Option<NonZeroDuration>,
    /// Optional shared lease authority for the retirement protocol.
    pub retirement_fence: Option<Fence>,
    pub(crate) invalidate_existence: Option<Arc<ExistenceInvalidator>>,
    /// The meter the controller registers its instruments on.
    pub(crate) meter: opentelemetry::metrics::Meter,
    /// How often metrics are collected (`[metrics] interval`). The oldest queued action of each
    /// tier and reason is refreshed from the queue at most this often.
    pub(crate) metrics_interval: MetricsInterval,
}

impl ControllerRuntime {
    /// Creates a [`ControllerRuntime`] with no optional collaborators.
    #[must_use]
    pub fn new(meter: opentelemetry::metrics::Meter, metrics_interval: MetricsInterval) -> Self {
        Self {
            observations: None,
            handoff: None,
            control_acquire_timeout: None,
            retirement_fence: None,
            invalidate_existence: None,
            meter,
            metrics_interval,
        }
    }

    /// Attaches a cooperative [`HandOff`] coordinator.
    #[must_use]
    #[allow(dead_code)] // Wired by controller runtime (WP D6).
    pub(crate) fn with_handoff(mut self, handoff: HandOff) -> Self {
        self.handoff = Some(handoff);
        self
    }
}

/// A runtime whose metrics go nowhere, for tests that do not observe them.
#[cfg(test)]
pub(crate) fn test_runtime() -> ControllerRuntime {
    use opentelemetry::metrics::MeterProvider as _;

    ControllerRuntime::new(
        opentelemetry_sdk::metrics::SdkMeterProvider::default().meter("gang.scheduler"),
        MetricsInterval::from_units(10),
    )
}

/// Serialized `REAPI v2` `Action` and `Command` pair eligible for inline delivery in `Assign`
/// (`§8.2`).
///
/// Both fields are supplied together; the actor inlines both only when
/// `action.len() + command.len() <= assign_inline_max`, otherwise both are omitted so the worker
/// fetches them from the CAS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineActionPayload {
    /// Serialized `REAPI v2` `Action` protobuf bytes.
    pub action: RawBytes,
    /// Serialized `REAPI v2` `Command` protobuf bytes.
    pub command: RawBytes,
}

/// Full client `Execute` request passed into the controller actor.
#[derive(Debug, Clone)]
pub struct ExecuteSpec {
    /// Pure scheduling admission request.
    pub request: AdmissionRequest,
    /// Authenticated caller identity for gate-tier (`priority >= 200`) audit logging (`§3.2`).
    pub caller: Option<Arc<Identity>>,
    /// Optional build observation origin for `ObservationSink` recording on completion.
    pub origin: Option<Origin>,
    /// Optional serialized `Action` + `Command` pair for inline `Assign` delivery (`§8.2`).
    pub inline: Option<InlineActionPayload>,
    /// Effective action execution timeout carried in `Assign.timeout`.
    pub timeout: Option<Duration>,
}

impl ExecuteSpec {
    /// Wraps a bare [`AdmissionRequest`] with no optional shell metadata.
    #[must_use]
    pub const fn new(request: AdmissionRequest) -> Self {
        Self {
            request,
            caller: None,
            origin: None,
            inline: None,
            timeout: None,
        }
    }
}

/// Optional shell-side completion payload carried alongside [`WorkerEvent::Completed`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CompletionPayload {
    /// Full `REAPI v2` `ActionResult` when execution and upload succeeded.
    pub result: Option<ActionResult>,
    /// Action process exit code for build observation recording.
    pub exit_code: i32,
    /// Whether the attempt carried an execution error for build observation recording.
    pub error: bool,
    /// Non-OK execution code when `Executed` reported an error before a result frame.
    pub execution_error_code: Option<i32>,
    /// Worker-reported input hydration measurements.
    pub input_fetch: Option<InputHydration>,
}

/// Outbound controller directive delivered on a worker session's bounded channel (`§8.2`).
#[derive(Debug, Clone, PartialEq)]
pub enum WorkerOutbound {
    /// Assigns an action attempt to the worker.
    Assign(Box<proto::Assign>),
    /// Requests immediate termination of an in-flight attempt.
    Kill(proto::Kill),
    /// Updates the worker's controller-driven draining flag.
    SetDraining(bool),
    /// Requests irreversible retirement on a capable session.
    Retire(proto::Retirement),
    /// Confirms that the controller has installed the requested evacuation cordon.
    EvacuationConfirmed(proto::EvacuationConfirmed),
    /// Ends this session after attempts finish so the worker redials the new leader.
    Rehome(RehomeReason),
}

impl WorkerOutbound {
    /// Converts this outbound directive into its `worker.v1` [`proto::ControllerMessage`] frame.
    #[must_use]
    pub fn into_proto(self) -> proto::ControllerMessage {
        let kind = match self {
            Self::Assign(assign) => ControllerKind::Assign(*assign),
            Self::Kill(kill) => ControllerKind::Kill(kill),
            Self::SetDraining(draining) => {
                ControllerKind::SetDraining(proto::SetDraining { draining })
            }
            Self::Rehome(_) => ControllerKind::Rehome(proto::Rehome {}),
            Self::Retire(request) => ControllerKind::Retire(request),
            Self::EvacuationConfirmed(confirmed) => ControllerKind::EvacuationConfirmed(confirmed),
        };
        proto::ControllerMessage { kind: Some(kind) }
    }
}

/// Handle returned to a worker session task after successful registration.
#[derive(Debug)]
pub struct RegisteredWorker {
    /// Generation-checked scheduler worker handle.
    pub key: WorkerKey,
    /// Controller-minted [`WorkerId`] returned to the worker in `Registered`.
    pub worker_id: WorkerId,
    /// Active lease epoch to advertise at registration, if the controller has a lease.
    pub leader_epoch: Option<u64>,
    /// Bounded outbound channel carrying controller directives.
    pub outbound: mpsc::Receiver<WorkerOutbound>,
}

/// Shell-level operation lifecycle state delivered over an [`OperationWatch`] stream.
#[derive(Debug, Clone, PartialEq)]
pub struct OperationWatchState {
    /// Canonical `REAPI` operation resource name.
    pub operation: OperationName,
    /// Current scheduler lifecycle stage update.
    pub update: OperationUpdate,
    /// Terminal `REAPI` `ActionResult` when completed with a result.
    pub result: Option<ActionResult>,
}

impl OperationWatchState {
    /// Constructs a [`OperationUpdate::Queued`] watch state for `operation`.
    #[must_use]
    pub const fn queued(operation: OperationName) -> Self {
        Self {
            operation,
            update: OperationUpdate::Queued,
            result: None,
        }
    }

    /// Returns `true` when this state represents a terminal operation lifecycle event.
    #[must_use]
    pub const fn is_terminal(&self) -> bool {
        is_terminal_update(&self.update)
    }
}

/// A client stream attached to an operation: the build the scheduler counts it under, and the
/// origin named in the log when it leaves.
#[derive(Debug, Clone, Default)]
pub struct Waiter {
    /// The build the scheduler counts the stream under.
    pub build: Option<BuildId>,
    /// The origin of the client, if it had one.
    pub origin: Option<Arc<Origin>>,
}

/// Active client subscription to an operation's lifecycle updates (`§5.10`).
///
/// Backed by a lag-safe `tokio::sync::watch` channel so the scheduler actor never blocks on slow
/// clients. Dropping this guard automatically notifies the actor (`ClientMsg::Unwatch`) so the
/// scheduler's watcher count stays accurate when client gRPC streams cancel or end.
#[derive(Debug)]
pub struct OperationWatch {
    key: OperationKey,
    name: OperationName,
    action_digest: Digest,
    receiver: watch::Receiver<OperationWatchState>,
    client_tx: mpsc::Sender<ClientMsg>,
    /// The client that submitted or joined the operation, detached again when it leaves.
    waiter: Waiter,
    unwatched: bool,
}

impl OperationWatch {
    pub(crate) const fn new(
        key: OperationKey,
        name: OperationName,
        action_digest: Digest,
        receiver: watch::Receiver<OperationWatchState>,
        client_tx: mpsc::Sender<ClientMsg>,
        waiter: Waiter,
        track_watcher: bool,
    ) -> Self {
        Self {
            key,
            name,
            action_digest,
            receiver,
            client_tx,
            waiter,
            unwatched: !track_watcher,
        }
    }

    /// Returns the scheduler's generation-checked [`OperationKey`].
    #[must_use]
    pub const fn key(&self) -> OperationKey {
        self.key
    }

    /// Returns the canonical `REAPI` [`OperationName`].
    #[must_use]
    pub const fn name(&self) -> &OperationName {
        &self.name
    }

    /// Returns the action digest from the operation's admission.
    #[must_use]
    pub const fn action_digest(&self) -> Digest {
        self.action_digest
    }

    /// Clones the most recently published [`OperationWatchState`].
    #[must_use]
    pub fn current(&self) -> OperationWatchState {
        self.receiver.borrow().clone()
    }

    /// Borrows the latest state and marks it seen.
    #[must_use]
    pub fn borrow_and_update(&mut self) -> watch::Ref<'_, OperationWatchState> {
        self.receiver.borrow_and_update()
    }

    /// Waits for the next state transition and returns the updated [`OperationWatchState`].
    ///
    /// # Errors
    ///
    /// Returns [`watch::error::RecvError`] once the operation has terminated and no further unseen
    /// updates remain.
    pub async fn changed(&mut self) -> Result<OperationWatchState, watch::error::RecvError> {
        self.receiver.changed().await?;
        Ok(self.receiver.borrow_and_update().clone())
    }

    /// Explicitly detaches this watcher by awaiting `ClientMsg::Unwatch` delivery.
    pub async fn close(mut self) {
        if !self.unwatched {
            self.unwatched = true;
            let _ = self
                .client_tx
                .send(ClientMsg::Unwatch {
                    operation: self.key,
                    waiter: std::mem::take(&mut self.waiter),
                })
                .await;
        }
    }
}

impl Drop for OperationWatch {
    fn drop(&mut self) {
        if self.unwatched {
            return;
        }
        self.unwatched = true;
        let msg = ClientMsg::Unwatch {
            operation: self.key,
            waiter: std::mem::take(&mut self.waiter),
        };
        if let Err(mpsc::error::TrySendError::Full(msg)) = self.client_tx.try_send(msg)
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let tx = self.client_tx.clone();
            handle.spawn(async move {
                let _ = tx.send(msg).await;
            });
        }
    }
}

/// Control-plane commands processed at priority 2 (strictly above worker and client lanes).
#[derive(Debug)]
pub enum ControlMsg {
    /// Project current scheduler state into a reused [`SchedulerSnapshot`].
    Snapshot {
        /// Caller-owned reusable buffer.
        into: SchedulerSnapshot,
        /// Reply channel returning the filled buffer.
        reply: oneshot::Sender<SchedulerSnapshot>,
    },
    /// Project running and queued actions bounded by `limits` into a reused [`ActionsView`].
    Actions {
        /// Listing truncation limits.
        limits: ListingLimits,
        /// Caller-owned reusable buffer.
        into: ActionsView,
        /// Reply channel returning the filled buffer.
        reply: oneshot::Sender<ActionsView>,
    },
    /// Set or clear persistent physical drain intent for `(fleet, instance)`.
    SetDraining {
        /// Target fleet name.
        fleet: gang_types::FleetName,
        /// Target physical instance identifier.
        instance: InstanceId,
        /// Desired draining state.
        draining: bool,
        /// Reply channel reporting whether the drain intent was applied.
        reply: oneshot::Sender<Result<(), PortError>>,
    },
    /// Permanently drain one instance for replacement.
    ReplaceInstance {
        /// Fleet of the instance.
        fleet: gang_types::FleetName,
        /// Physical instance identifier.
        instance: InstanceId,
        /// Exact standby session to activate, if the fleet has no free dispatch slots.
        standby: Option<WorkerId>,
        /// Why the instance is replaced; a swap is always a rollout.
        reason: ReplacementReason,
        /// Result of installing the replacement intent.
        reply: oneshot::Sender<Result<(), CordonError>>,
    },
    /// Requests or returns an authorization to retire a drained session generation.
    RetireWorker {
        /// The observed worker, not a later reconnect of the same instance.
        worker: WorkerId,
        /// The provider-observed instance incarnation.
        incarnation: Timestamp,
        /// The authorization when the drain protocol finished.
        reply: oneshot::Sender<Option<WorkerRetirementApproval>>,
    },
    /// Retain physical cordons present in `census`, pruning entries absent longer than `grace`.
    RetainDrains {
        /// Current monotonic tick.
        now: Tick,
        /// Absence grace period before pruning cordons.
        grace: Duration,
        /// Compact provider instance census.
        census: Census,
        /// Reply channel signalling completion.
        reply: oneshot::Sender<()>,
    },
    /// Freeze dispatch/registration, drain connected workers, initiate public GOAWAY, and fill
    /// `into`.
    HandOff {
        /// Whether pre-handoff public streams are complete (overridden by attached [`HandOff`]).
        public_complete: bool,
        /// Caller-owned reusable drain snapshot.
        into: ControllerDrain,
        /// Reply channel returning the filled drain snapshot or [`HandOffError`].
        reply: oneshot::Sender<Result<ControllerDrain, HandOffError>>,
    },
    /// Refresh drain progress without activating handoff if inactive.
    RefreshDrain {
        /// Whether pre-handoff public streams are complete (overridden by attached [`HandOff`]).
        public_complete: bool,
        /// Caller-owned reusable drain snapshot.
        into: ControllerDrain,
        /// Reply channel returning the filled drain snapshot or [`HandOffError`].
        reply: oneshot::Sender<Result<ControllerDrain, HandOffError>>,
    },
    /// Snapshot live learned resource and duration histories into `into`.
    LearnedHistory {
        /// Wall-clock reading for expiration filtering.
        now: Timestamp,
        /// Caller-owned reusable buffer.
        into: Vec<LearnedHistory>,
        /// Reply channel returning the filled buffer.
        reply: oneshot::Sender<Vec<LearnedHistory>>,
    },
    /// Drain the changes to the learned resource and duration histories.
    LearnedChanges {
        /// Wall-clock reading for expiration filtering.
        now: Timestamp,
        /// Reply channel returning the changes, each key once.
        reply: oneshot::Sender<Vec<LearnedChange>>,
    },
    /// Restore compatible live learned resource and duration histories.
    RestoreLearnedHistory {
        /// Wall-clock reading for expiration filtering.
        now: Timestamp,
        /// Persisted records to restore.
        records: Vec<LearnedHistory>,
        /// Reply channel reporting success or [`SketchError`].
        reply: oneshot::Sender<Result<usize, SketchError>>,
    },
    /// Cooperatively stop the actor and retain [`gang_scheduler::Learned`] in [`LearnedSlot`].
    Shutdown {
        /// Reply channel signalled after learned state is retained and channels are closed.
        reply: oneshot::Sender<()>,
    },
}

struct WorkerRegistrationRequest {
    registration: Box<WorkerRegistration>,
    admission: Option<proto::AdmissionState>,
    instance_proof: Option<(Ec2InstanceArn, Timestamp)>,
    role_only_expires: Option<Timestamp>,
    session_version: Option<RecordVersion>,
    reply: oneshot::Sender<Result<RegisteredWorker, RegisterError>>,
}

/// Worker-plane messages processed at priority 3 (below timers and control, above clients).
#[derive(Debug)]
pub enum WorkerMsg {
    /// Update a session’s admission state and request evacuation if needed.
    Admission {
        /// The session that reported the update.
        worker: WorkerKey,
        /// The advisory provider signal.
        evacuation: Option<WorkerEvacuation>,
        /// Irreversible retirement or previously confirmed evacuation.
        admission: Option<proto::AdmissionState>,
    },
    /// Register a newly connected worker generation and bind its bounded outbound channel.
    Register {
        /// Registration payload from the worker's initial `Register` frame.
        registration: Box<WorkerRegistration>,
        /// Admission state carried across session generations.
        admission: Option<proto::AdmissionState>,
        /// Certificate-bound instance ARN and the proof's expiry, when supplied.
        instance_proof: Option<(Ec2InstanceArn, Timestamp)>,
        /// The verified role-only client certificate's expiry, when supplied.
        role_only_expires: Option<Timestamp>,
        /// Durable version of this admission, if the provider requires one.
        session_version: Option<RecordVersion>,
        /// Reply channel delivering the registered handle and outbound receiver.
        reply: oneshot::Sender<Result<RegisteredWorker, RegisterError>>,
    },
    /// Deliver one inbound worker protocol event with optional shell-side completion payload.
    Event {
        /// Connected worker handle.
        worker: WorkerKey,
        /// Pure scheduler worker event.
        event: WorkerEvent,
        /// Optional shell-side `REAPI` completion payload for [`WorkerEvent::Completed`].
        completion: Option<Box<CompletionPayload>>,
    },
    /// Report that a worker session disconnected.
    Lost {
        /// Disconnected worker handle.
        worker: WorkerKey,
    },
    /// The worker acknowledged a retirement directive sent on this generation.
    Retired {
        /// Connected worker handle.
        worker: WorkerKey,
        /// The echoed directive, including the epoch and incarnation.
        acknowledgment: proto::Retirement,
    },
}

/// Client-plane messages processed at priority 4 (lowest priority, batched by `scheduler_batch`).
#[derive(Debug)]
pub enum ClientMsg {
    /// Gets live or retained attribution without attaching an operation watcher.
    OperationAttribution {
        /// The parent operation's UUID.
        id: OperationId,
        /// The operation when present under the shared retention policy.
        reply: oneshot::Sender<Option<OperationAttribution>>,
    },
    /// Admit or deduplicate a client `Execute` request and subscribe to its lifecycle updates.
    Execute {
        /// Full execution specification and optional shell metadata.
        spec: Box<ExecuteSpec>,
        /// Reply channel delivering an [`OperationWatch`] or [`ExecuteError`].
        reply: oneshot::Sender<Result<OperationWatch, ExecuteError>>,
    },
    /// Attach a watcher to an existing operation by canonical name.
    Watch {
        /// Canonical `REAPI` operation resource name.
        operation: OperationName,
        /// The origin of the client that attaches, if it has one.
        origin: Option<Origin>,
        /// Reply channel delivering an [`OperationWatch`], or `None` if unknown.
        reply: oneshot::Sender<Option<OperationWatch>>,
    },
    /// Detach one watcher from an operation, arming `client_action_timeout` if count hits zero.
    Unwatch {
        /// Target operation handle.
        operation: OperationKey,
        /// The client that stopped watching.
        waiter: Waiter,
    },
    /// Cancel an operation immediately, dequeuing or emitting `Kill(Cancelled)`.
    Cancel {
        /// Target operation handle.
        operation: OperationKey,
        /// Reply channel signalled once cancellation has been applied.
        reply: oneshot::Sender<()>,
    },
}

/// Bounded actor inbox receivers owned exclusively by [`run_actor`].
#[derive(Debug)]
pub(crate) struct ActorInboxes {
    pub(crate) control_rx: mpsc::Receiver<ControlMsg>,
    pub(crate) worker_rx: mpsc::Receiver<WorkerMsg>,
    pub(crate) client_rx: mpsc::Receiver<ClientMsg>,
    pub(crate) client_tx: mpsc::Sender<ClientMsg>,
}

/// Shell-side metadata retained for non-terminal operations until terminal completion/expiry.
#[derive(Debug)]
struct OperationShellMeta {
    id: OperationId,
    platform: BTreeMap<String, String>,
    origin: Option<Arc<Origin>>,
    inline: Option<InlineActionPayload>,
    timeout: Option<Duration>,
    attribution: Option<OperationAttribution>,
    /// When the operation last logged a line while queued: the "still queued" line is rate
    /// limited from here.
    last_queued_log: Tick,
}

/// Context queued alongside `Effect::AuditGateTier` during an `Execute` admission step.
#[derive(Debug)]
struct AuditContext {
    caller: Option<Arc<Identity>>,
    operation: OperationName,
}

/// Selects the inline `(action, command)` pair for `worker.v1::Assign` (`§8.2`).
///
/// Both fields are returned `Some` if and only if `payload` is present and
/// `action.len() + command.len() <= assign_inline_max`; otherwise both are `None`.
#[must_use]
pub fn select_inline_payload(
    payload: Option<&InlineActionPayload>,
    assign_inline_max: Bytes,
) -> (Option<RawBytes>, Option<RawBytes>) {
    let Some(pair) = payload else {
        return (None, None);
    };
    let total = pair.action.len().saturating_add(pair.command.len());
    if total <= assign_inline_max.as_usize() {
        (Some(pair.action.clone()), Some(pair.command.clone()))
    } else {
        (None, None)
    }
}

/// Maps a scheduler [`KillReason`] onto its wire `worker.v1::KillReason` enum value.
#[must_use]
pub const fn map_kill_reason(reason: KillReason) -> proto::KillReason {
    match reason {
        KillReason::Cancelled | KillReason::AckTimeout => proto::KillReason::Cancelled,
        KillReason::DeadlineExceeded => proto::KillReason::DeadlineExceeded,
    }
}

const fn is_terminal_update(update: &OperationUpdate) -> bool {
    matches!(
        update,
        OperationUpdate::Completed | OperationUpdate::Failed(_) | OperationUpdate::Cancelled(_)
    )
}

fn timestamp_to_proto(ts: Timestamp) -> prost_types::Timestamp {
    let millis = ts.as_unix_millis();
    let seconds = i64::try_from(millis / 1_000).unwrap_or(i64::MAX);
    let nanos = i32::try_from((millis % 1_000) * 1_000_000).unwrap_or(0);
    prost_types::Timestamp { seconds, nanos }
}

fn duration_to_proto(duration: Duration) -> prost_types::Duration {
    let seconds = i64::try_from(duration.as_secs()).unwrap_or(i64::MAX);
    let nanos = i32::try_from(duration.subsec_nanos()).unwrap_or(0);
    prost_types::Duration { seconds, nanos }
}

/// Runs the single-owner scheduler actor loop until [`ControlMsg::Shutdown`] or all inboxes close,
/// then stores [`Scheduler::into_learned`] into `learned_slot` before dropping receivers (`§5.10`,
/// `§6.1`).
pub(crate) async fn run_actor<C: Clock + Send + Sync + 'static>(
    scheduler: Scheduler,
    clock: Arc<C>,
    config: ActorConfig,
    learned_slot: LearnedSlot,
    runtime: ControllerRuntime,
    inboxes: ActorInboxes,
) {
    let mut actor = ControllerActor::new(scheduler, clock, config, runtime, inboxes);

    actor.run_loop().await;

    // §6.1: store `Retained(learned)` BEFORE dropping `control_rx` so any concurrent reader whose
    // `Live(tx)` send/reply fails is guaranteed to see `Retained` on re-lock.
    let ControllerActor {
        scheduler,
        shutdown_reply,
        control_rx,
        worker_rx,
        client_rx,
        client_tx,
        worker_outbound,
        op_watches,
        ..
    } = actor;
    let learned = scheduler.into_learned();
    learned_slot.retain(learned);

    // Drop all inbox, outbound, and watcher channels before acknowledging Shutdown.
    drop((
        control_rx,
        worker_rx,
        client_rx,
        client_tx,
        worker_outbound,
        op_watches,
    ));
    if let Some(reply) = shutdown_reply {
        let _ = reply.send(());
    }
}

#[derive(Clone, Copy)]
struct AssignmentCpu {
    weight: CpuWeight,
    guaranteed: bool,
    priority: i32,
}

const HEADROOM_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

struct ControllerActor<C> {
    scheduler: Scheduler,
    clock: Arc<C>,
    config: ActorConfig,
    observations: Option<ObservationSink>,
    handoff: Option<HandOff>,
    invalidate_existence: Option<Arc<ExistenceInvalidator>>,
    retirement_fence: Option<Fence>,
    control_rx: mpsc::Receiver<ControlMsg>,
    worker_rx: mpsc::Receiver<WorkerMsg>,
    client_rx: mpsc::Receiver<ClientMsg>,
    client_tx: mpsc::Sender<ClientMsg>,
    control_closed: bool,
    worker_closed: bool,
    client_closed: bool,
    worker_outbound: HashMap<WorkerKey, WorkerChannel>,
    op_watches: HashMap<OperationKey, watch::Sender<OperationWatchState>>,
    op_meta: HashMap<OperationKey, OperationShellMeta>,
    live_aliases: HashMap<OperationId, OperationKey>,
    effects: Effects,
    headroom_holds: Counter<u64>,
    headroom_workers: Gauge<u64>,
    headroom_age: Gauge<f64>,
    pending_gauges: PendingGauges,
    pending_count_revision: Option<u64>,
    capacity_mismatch: CapacityMismatchGauge,
    /// When the oldest queued ticks that are not known may next be repaired from the queue.
    pending_repair_due: Option<Tick>,
    pending_repaired: Option<Tick>,
    metrics_interval: Duration,
    dispatch_segments: Counter<u64>,
    scan_entries: Counter<u64>,
    cpu_starved_samples: Counter<u64>,
    admission_refusals: Counter<u64>,
    backfill_assignments: Counter<u64>,
    backfill_preemptions: Counter<u64>,
    backfill_fence_refused: Counter<u64>,
    backfill_wasted_cpu: Counter<f64>,
    backfill_head_wait: Histogram<f64>,
    backfill_head_overrun: Histogram<f64>,
    next_headroom_sample: Option<Tick>,
    queue_metrics: QueueMetrics,
    next_queue_sample: Option<Tick>,
    effect_scratch: Effects,
    terminal_cleanup: Vec<OperationKey>,
    terminal_operations: RetainedOperations,
    pending_audit: VecDeque<AuditContext>,
    pending_completion: Option<CompletionPayload>,
    /// How often an operation that is still queued says so.
    queued_log_interval: Duration,
    /// When the operations still queued were last swept for a line of their own.
    last_queued_sweep: Tick,
    queued_scratch: Vec<OperationKey>,
    shutdown_reply: Option<oneshot::Sender<()>>,
}

struct WorkerChannel {
    outbound: mpsc::Sender<WorkerOutbound>,
    instance_proof: Option<(Ec2InstanceArn, Timestamp)>,
    role_only_expires: Option<Timestamp>,
    session_version: Option<RecordVersion>,
    evacuation: Option<WorkerEvacuation>,
    request: Option<proto::Retirement>,
    reported_retiring: bool,
    acknowledged: bool,
}

impl WorkerChannel {
    fn instance_bound(&self, now: Timestamp) -> Option<bool> {
        if let Some((_, expires)) = self.instance_proof.as_ref() {
            Some(*expires > now)
        } else {
            self.session_version.map(|_| false)
        }
    }
}

/// The reason a worker's own report gives for replacing its instance: the provider's evacuation
/// signal when it sent one, otherwise the worker's retirement.
fn reported_replacement(evacuation: Option<WorkerEvacuation>) -> ReplacementReason {
    evacuation.map_or(ReplacementReason::Retirement, ReplacementReason::from)
}

/// Whether an admission state says the worker already refuses work: it is retiring, or an
/// earlier release confirmed a rebalance recommendation to it, which that worker latches and never
/// clears. The controller no longer confirms a recommendation, but such a worker still declines
/// every assignment, so it is drained like a retiring one.
fn refuses_work(state: proto::AdmissionState) -> bool {
    state.retiring || state.evacuating() == proto::EvacuationReason::RebalanceRecommendation
}

/// The evacuation a worker's request asks for. A rebalance recommendation asks for none: workers
/// of earlier releases still report it, and acting on it gave up machines the provider never
/// took. A worker that has already applied one is a state, not a request: see [`refuses_work`].
pub(crate) fn reported_evacuation(reason: proto::EvacuationReason) -> Option<WorkerEvacuation> {
    match reason {
        proto::EvacuationReason::Unspecified | proto::EvacuationReason::RebalanceRecommendation => {
            None
        }
        proto::EvacuationReason::SpotInterruption => Some(WorkerEvacuation::SpotInterruption),
    }
}

fn dispatch_segments_counter(meter: &opentelemetry::metrics::Meter) -> Counter<u64> {
    meter
        .u64_counter("gang.scheduler.dispatch.segment")
        .with_description("Dispatches by the part of the queue scan that found them")
        .build()
}

/// Queued entries the dispatch scans evaluated, by scan segment and by how the evaluation ended.
fn scan_entries_counter(meter: &opentelemetry::metrics::Meter) -> Counter<u64> {
    meter
        .u64_counter("gang.scheduler.scan.entries")
        .with_description("Queued entries the dispatch scans evaluated, by segment and outcome")
        .build()
}

/// Naturally exited attempts whose CPU sample was skipped because co-residents starved them below
/// their assigned CPU reservation.
fn cpu_starved_samples_counter(meter: &opentelemetry::metrics::Meter) -> Counter<u64> {
    meter
        .u64_counter("gang.scheduler.cpu.starved_samples")
        .with_description(
            "Naturally exited attempts whose CPU sample was skipped because co-residents starved them below their assigned reservation",
        )
        .build()
}

fn admission_refusals_counter(meter: &opentelemetry::metrics::Meter) -> Counter<u64> {
    meter
        .u64_counter("gang.scheduler.admission.refusals")
        .with_description("Requests admission refused because no fleet accepts them, by reason")
        .build()
}

impl<C: Clock + 'static> ControllerActor<C> {
    fn new(
        scheduler: Scheduler,
        clock: Arc<C>,
        config: ActorConfig,
        runtime: ControllerRuntime,
        inboxes: ActorInboxes,
    ) -> Self {
        let meter = runtime.meter.clone();
        let clock_dyn: Arc<dyn Clock> = clock.clone();
        let queue_metrics = QueueMetrics::new(
            &meter,
            scheduler
                .capacity()
                .current()
                .fleets()
                .iter()
                .map(FleetProperties::name),
        );
        let capacity_mismatch = CapacityMismatchGauge::register(&meter, scheduler.capacity());
        let actions = &scheduler.policy().actions;
        let terminal_operations = RetainedOperations::new(
            actions.retained_operations_memory_budget.get().as_usize(),
            actions.retain_completed_for.get(),
        );
        let actions_queued_log_interval = actions.queued_log_interval.into();
        let clock_now = clock.monotonic();
        Self {
            scheduler,
            clock,
            config,
            observations: runtime.observations,
            handoff: runtime.handoff,
            invalidate_existence: runtime.invalidate_existence,
            retirement_fence: runtime.retirement_fence,
            control_rx: inboxes.control_rx,
            worker_rx: inboxes.worker_rx,
            client_rx: inboxes.client_rx,
            client_tx: inboxes.client_tx,
            control_closed: false,
            worker_closed: false,
            client_closed: false,
            worker_outbound: HashMap::new(),
            op_watches: HashMap::new(),
            op_meta: HashMap::new(),
            live_aliases: HashMap::new(),
            effects: Effects::with_capacity(64),
            headroom_holds: meter
                .u64_counter("gang.scheduler.headroom.holds")
                .with_description("Worker headroom hold transitions")
                .build(),
            headroom_workers: meter
                .u64_gauge("gang.scheduler.headroom.held_workers")
                .with_description("Workers held for queue heads by fleet and priority tier")
                .build(),
            headroom_age: meter
                .f64_gauge("gang.scheduler.headroom.age")
                .with_unit("s")
                .with_description(
                    "Age of the oldest worker hold for a queue head by fleet and priority tier",
                )
                .build(),
            pending_gauges: PendingGauges::register(&meter, clock_dyn),
            pending_count_revision: None,
            capacity_mismatch,
            pending_repair_due: None,
            pending_repaired: None,
            metrics_interval: runtime.metrics_interval.into(),
            dispatch_segments: dispatch_segments_counter(&meter),
            scan_entries: scan_entries_counter(&meter),
            cpu_starved_samples: cpu_starved_samples_counter(&meter),
            admission_refusals: admission_refusals_counter(&meter),
            backfill_assignments: meter
                .u64_counter("gang.scheduler.backfill.assignments")
                .build(),
            backfill_preemptions: meter
                .u64_counter("gang.scheduler.backfill.preemptions")
                .build(),
            backfill_fence_refused: meter
                .u64_counter("gang.scheduler.backfill.fence_refused")
                .build(),
            backfill_wasted_cpu: meter
                .f64_counter("gang.scheduler.backfill.wasted_cpu")
                .with_unit("s")
                .build(),
            backfill_head_wait: meter
                .f64_histogram("gang.scheduler.backfill.head_wait")
                .with_unit("s")
                .build(),
            backfill_head_overrun: meter
                .f64_histogram("gang.scheduler.backfill.head_overrun")
                .with_unit("s")
                .build(),
            next_headroom_sample: None,
            queue_metrics,
            next_queue_sample: None,
            effect_scratch: Effects::with_capacity(64),
            terminal_cleanup: Vec::new(),
            terminal_operations,
            pending_audit: VecDeque::new(),
            pending_completion: None,
            queued_log_interval: actions_queued_log_interval,
            last_queued_sweep: clock_now,
            queued_scratch: Vec::new(),
            shutdown_reply: None,
        }
    }

    fn now(&self) -> Now {
        Now {
            tick: self.clock.monotonic(),
            wall: self.clock.wall(),
        }
    }

    async fn run_loop(&mut self) {
        self.record_headroom_metrics(self.clock.monotonic());
        self.sample_queue_metrics(self.clock.monotonic());
        while !(self.control_closed && self.worker_closed && self.client_closed) {
            if self.run_iteration().await {
                break;
            }
        }
    }

    async fn run_iteration(&mut self) -> bool {
        let next_deadline = [
            self.scheduler.next_deadline(),
            self.terminal_operations.next_expiry(),
            self.next_headroom_sample,
            self.next_queue_sample,
            self.pending_repair_due,
            self.next_queued_sweep(),
        ]
        .into_iter()
        .flatten()
        .min();
        let sleep = next_deadline.map(|deadline| self.clock.sleep_until(deadline));
        let has_deadline = sleep.is_some();
        let timer_fut = async {
            if let Some(sleep) = sleep {
                sleep.await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(timer_fut);

        let control_open = !self.control_closed;
        let worker_open = !self.worker_closed;
        let client_open = !self.client_closed;

        let mut control = None;
        let mut worker = None;
        let mut client = None;
        tokio::select! {
            () = &mut timer_fut, if has_deadline => {}
            msg = self.control_rx.recv(), if control_open => {
                control = msg;
                self.control_closed = control.is_none();
            }
            msg = self.worker_rx.recv(), if worker_open => {
                worker = msg;
                self.worker_closed = worker.is_none();
            }
            msg = self.client_rx.recv(), if client_open => {
                client = msg;
                self.client_closed = client.is_none();
            }
        }
        self.advance_due_timers(self.now());
        if let Some(first) = control.or_else(|| self.control_rx.try_recv().ok())
            && self.handle_control_batch(first)
        {
            return true;
        }
        if let Some(first) = worker.or_else(|| self.worker_rx.try_recv().ok()) {
            self.handle_worker_batch(first);
        }
        if let Some(first) = client.or_else(|| self.client_rx.try_recv().ok()) {
            self.handle_client_batch(first);
        }
        false
    }

    fn advance_due_timers(&mut self, now: Now) {
        self.terminal_operations.expire(now.tick);
        if self
            .scheduler
            .next_deadline()
            .is_some_and(|deadline| deadline <= now.tick)
        {
            self.scheduler.on_timer(now, &mut self.effects);
            self.drain_effects(now);
        }
        if self
            .next_headroom_sample
            .is_some_and(|deadline| deadline <= now.tick)
        {
            self.record_headroom_metrics(now.tick);
        }
        if self
            .next_queue_sample
            .is_some_and(|deadline| deadline <= now.tick)
        {
            self.sample_queue_metrics(now.tick);
        }
        if self
            .pending_repair_due
            .is_some_and(|deadline| deadline <= now.tick)
        {
            self.repair_pending_oldest(now.tick);
        }
        if self
            .next_queued_sweep()
            .is_some_and(|deadline| deadline <= now.tick)
        {
            self.log_still_queued(now.tick);
        }
    }

    /// Drains `first` and all currently queued `control_rx` messages (`§5.10`).
    /// Returns `true` when [`ControlMsg::Shutdown`] requests actor termination.
    fn handle_control_batch(&mut self, first: ControlMsg) -> bool {
        if self.handle_control_msg(first) {
            return true;
        }
        loop {
            match self.control_rx.try_recv() {
                Ok(msg) => {
                    if self.handle_control_msg(msg) {
                        return true;
                    }
                }
                Err(mpsc::error::TryRecvError::Empty) => return false,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    self.control_closed = true;
                    return false;
                }
            }
        }
    }

    /// Prunes cordons absent from `census` at the caller's `tick`, then publishes the effects.
    fn retain_drains(&mut self, now: Now, tick: Tick, grace: Duration, census: &Census) {
        self.scheduler
            .retain_drains(now, tick, grace, census, &mut self.effects);
        self.drain_effects(now);
    }

    fn handle_control_msg(&mut self, msg: ControlMsg) -> bool {
        let now = self.now();
        match msg {
            ControlMsg::Snapshot { mut into, reply } => {
                self.advance_due_timers(now);
                self.scheduler.snapshot(now, &mut into);
                self.mark_worker_bindings(&mut into, now.wall);
                let _ = reply.send(into);
            }
            ControlMsg::Actions {
                limits,
                mut into,
                reply,
            } => {
                self.advance_due_timers(now);
                self.scheduler.actions(limits, &mut into);
                let _ = reply.send(into);
            }
            ControlMsg::SetDraining {
                fleet,
                instance,
                draining,
                reply,
            } => {
                self.set_draining(now, &fleet, &instance, draining, reply);
            }
            ControlMsg::ReplaceInstance {
                fleet,
                instance,
                standby,
                reason,
                reply,
            } => {
                self.replace_instance(now, &fleet, &instance, standby.as_ref(), reason, reply);
            }
            ControlMsg::RetireWorker {
                worker,
                incarnation,
                reply,
            } => {
                let _ = reply.send(self.retire_worker(now, &worker, incarnation));
            }
            ControlMsg::RetainDrains {
                now: tick,
                grace,
                census,
                reply,
            } => {
                self.retain_drains(now, tick, grace, &census);
                let _ = reply.send(());
            }
            ControlMsg::HandOff {
                public_complete,
                into,
                reply,
            } => {
                self.handle_hand_off(now, public_complete, into, reply);
            }
            ControlMsg::RefreshDrain {
                public_complete,
                into,
                reply,
            } => {
                self.handle_refresh_drain(now, public_complete, into, reply);
            }
            ControlMsg::LearnedHistory {
                now: wall,
                mut into,
                reply,
            } => {
                self.scheduler.learned_history(wall, &mut into);
                let _ = reply.send(into);
            }
            ControlMsg::LearnedChanges { now: wall, reply } => {
                let mut changes = Vec::new();
                self.scheduler.learned_history_changes(wall, &mut changes);
                let _ = reply.send(changes);
            }
            ControlMsg::RestoreLearnedHistory {
                now: wall,
                records,
                reply,
            } => {
                let res = self.scheduler.restore_learned_history(wall, &records);
                let _ = reply.send(res);
            }
            ControlMsg::Shutdown { reply } => {
                self.shutdown_reply = Some(reply);
                return true;
            }
        }
        false
    }

    fn replace_instance(
        &mut self,
        now: Now,
        fleet: &gang_types::FleetName,
        instance: &InstanceId,
        standby: Option<&WorkerId>,
        reason: ReplacementReason,
        reply: oneshot::Sender<Result<(), CordonError>>,
    ) {
        let result = if let Some(standby) = standby {
            self.scheduler
                .swap_instance(now, fleet, instance, standby, &mut self.effects)
        } else {
            self.scheduler
                .replace_instance(now, fleet, instance, reason, &mut self.effects)
        };
        self.drain_effects(now);
        let _ = reply.send(result);
    }

    fn handle_hand_off(
        &mut self,
        now: Now,
        public_complete: bool,
        mut into: ControllerDrain,
        reply: oneshot::Sender<Result<ControllerDrain, HandOffError>>,
    ) {
        self.advance_due_timers(now);
        let effective_public_complete = if let Some(handoff) = &self.handoff {
            handoff.begin();
            handoff.public_complete()
        } else {
            public_complete
        };
        let res =
            self.scheduler
                .hand_off(now, effective_public_complete, &mut into, &mut self.effects);
        self.drain_effects(now);
        let _ = reply.send(res.map(|()| into));
    }

    fn handle_refresh_drain(
        &mut self,
        now: Now,
        public_complete: bool,
        mut into: ControllerDrain,
        reply: oneshot::Sender<Result<ControllerDrain, HandOffError>>,
    ) {
        self.advance_due_timers(now);
        let effective_public_complete = self
            .handoff
            .as_ref()
            .map_or(public_complete, HandOff::public_complete);
        let res = if self.scheduler.handoff().is_active() {
            self.scheduler
                .hand_off(now, effective_public_complete, &mut into, &mut self.effects)
        } else {
            let mut rehome = Vec::new();
            self.scheduler.handoff().refresh_drain(
                now.wall,
                self.scheduler.workers(),
                effective_public_complete,
                |worker| self.scheduler.attempts().latest_attempt_deadline(worker),
                &mut into,
                &mut rehome,
            )
        };
        self.drain_effects(now);
        let _ = reply.send(res.map(|()| into));
    }

    fn handle_worker_batch(&mut self, first: WorkerMsg) {
        self.handle_worker_msg(first);
        let batch_limit = self.config.scheduler_batch.get();
        let mut processed = 1;
        while processed < batch_limit {
            match self.worker_rx.try_recv() {
                Ok(msg) => {
                    self.handle_worker_msg(msg);
                    processed += 1;
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    self.worker_closed = true;
                    break;
                }
            }
        }
    }

    fn set_draining(
        &mut self,
        now: Now,
        fleet: &gang_types::FleetName,
        instance: &InstanceId,
        draining: bool,
        reply: oneshot::Sender<Result<(), PortError>>,
    ) {
        let res = if !draining && !self.can_cancel_drain(fleet, instance) {
            Err(PortError::refused(Rejection::WorkerRetiring))
        } else {
            self.scheduler
                .set_draining(now, fleet, instance, draining, &mut self.effects)
                .map_err(PortError::backend)
        };
        self.drain_effects(now);
        let _ = reply.send(res);
    }

    fn register_worker(&mut self, now: Now, request: WorkerRegistrationRequest) {
        let WorkerRegistrationRequest {
            registration,
            admission,
            instance_proof,
            role_only_expires,
            session_version,
            reply,
        } = request;
        if reply.is_closed() {
            return;
        }
        if session_version.is_some() && self.retirement_epoch().is_none() {
            let _ = reply.send(Err(RegisterError::HandingOff));
            return;
        }
        let evacuation = admission
            .as_ref()
            .and_then(|state| reported_evacuation(state.evacuating()));
        let reported_retiring = admission.as_ref().is_some_and(|state| refuses_work(*state));
        if reported_retiring || evacuation.is_some() {
            let _ = self.scheduler.replace_instance(
                now,
                &registration.fleet,
                &registration.instance,
                reported_replacement(evacuation),
                &mut self.effects,
            );
        }
        match self
            .scheduler
            .register(now, *registration, &mut self.effects)
        {
            Ok(key) => {
                let Some(worker_id) = self.scheduler.workers().get(key).map(|w| w.id.clone())
                else {
                    self.drain_effects(now);
                    return;
                };
                let (out_tx, out_rx) = mpsc::channel(self.config.worker_outbound_depth.get());
                self.worker_outbound.insert(
                    key,
                    WorkerChannel {
                        outbound: out_tx,
                        instance_proof,
                        role_only_expires,
                        session_version,
                        evacuation,
                        request: None,
                        reported_retiring,
                        acknowledged: false,
                    },
                );
                let registered = RegisteredWorker {
                    key,
                    worker_id,
                    leader_epoch: self.retirement_epoch().map(LeaseEpoch::get),
                    outbound: out_rx,
                };
                if reply.send(Ok(registered)).is_err() {
                    // Caller dropped before taking the outbound stream: evict cleanly.
                    self.worker_outbound.remove(&key);
                    self.scheduler.on_worker_lost(now, key, &mut self.effects);
                } else {
                    self.log_worker_binding(key, now.wall);
                }
                self.drain_effects(now);
            }
            Err(err) => {
                let _ = reply.send(Err(err));
            }
        }
    }

    fn handle_worker_msg(&mut self, msg: WorkerMsg) {
        let now = self.now();
        match msg {
            WorkerMsg::Register {
                registration,
                admission,
                instance_proof,
                role_only_expires,
                session_version,
                reply,
            } => {
                self.register_worker(
                    now,
                    WorkerRegistrationRequest {
                        registration,
                        admission,
                        instance_proof,
                        role_only_expires,
                        session_version,
                        reply,
                    },
                );
            }
            WorkerMsg::Event {
                worker,
                event,
                completion,
            } => {
                self.pending_completion = completion.map(|payload| *payload);
                if let WorkerEvent::Completed(completed) = &event {
                    self.observe_worker_completion(now, worker, completed);
                }
                self.scheduler
                    .on_worker(now, worker, event, &mut self.effects);
                self.drain_effects(now);
            }
            WorkerMsg::Lost { worker } => {
                self.worker_outbound.remove(&worker);
                self.scheduler
                    .on_worker_lost(now, worker, &mut self.effects);
                self.drain_effects(now);
            }
            WorkerMsg::Retired {
                worker,
                acknowledgment,
            } => {
                if self.retirement_epoch().map(LeaseEpoch::get) == Some(acknowledgment.epoch)
                    && let Some(channel) = self.worker_outbound.get_mut(&worker)
                    && channel
                        .instance_proof
                        .as_ref()
                        .is_some_and(|(_, expires)| now.wall < *expires)
                    && channel.request.as_ref() == Some(&acknowledgment)
                    && self.scheduler.workers().get(worker).is_some_and(|worker| {
                        worker.drain().is_draining() && worker.inflight_attempts == 0
                    })
                {
                    channel.acknowledged = true;
                }
            }
            WorkerMsg::Admission {
                worker,
                evacuation,
                admission,
            } => {
                if let Some(admission) = admission {
                    self.restore_worker_admission(now, worker, admission);
                }
                if let Some(evacuation) = evacuation {
                    self.evacuate(now, worker, evacuation);
                }
            }
        }
    }

    fn retirement_epoch(&self) -> Option<LeaseEpoch> {
        self.retirement_fence.as_ref()?.active_epoch()
    }

    fn log_worker_binding(&self, key: WorkerKey, now: Timestamp) {
        if let Some(worker) = self.scheduler.workers().get(key)
            && let Some(instance_bound) = self
                .worker_outbound
                .get(&key)
                .and_then(|channel| channel.instance_bound(now))
        {
            tracing::info!(
                worker = %worker.id,
                fleet = %worker.fleet_name,
                instance = %worker.instance,
                instance_bound,
                "registered worker session"
            );
        }
    }

    fn mark_worker_bindings(&self, snapshot: &mut SchedulerSnapshot, now: Timestamp) {
        let registry = self.scheduler.workers();
        for worker in &mut snapshot.workers {
            let channel = registry
                .lookup_id(&worker.id)
                .and_then(|key| self.worker_outbound.get(&key));
            worker.placement.instance_bound =
                channel.and_then(|channel| channel.instance_bound(now));
            worker.placement.role_only_expires =
                channel.and_then(|channel| channel.role_only_expires);
        }
    }

    fn can_cancel_drain(&self, fleet: &gang_types::FleetName, instance: &InstanceId) -> bool {
        !self.worker_outbound.iter().any(|(key, channel)| {
            (channel.request.is_some() || channel.reported_retiring || channel.evacuation.is_some())
                && self.scheduler.workers().get(*key).is_some_and(|worker| {
                    &worker.fleet_name == fleet && worker.instance.as_ref() == instance
                })
        })
    }

    fn restore_worker_admission(
        &mut self,
        now: Now,
        key: WorkerKey,
        admission: proto::AdmissionState,
    ) {
        if self.retirement_epoch().is_none() {
            return;
        }
        let Some(channel) = self.worker_outbound.get_mut(&key) else {
            return;
        };
        if channel.session_version.is_none()
            || channel
                .instance_proof
                .as_ref()
                .is_none_or(|(_, expiry)| *expiry <= now.wall)
        {
            return;
        }
        let evacuation = reported_evacuation(admission.evacuating());
        let refuses = refuses_work(admission);
        let newly_retiring = refuses && !channel.reported_retiring;
        channel.reported_retiring |= refuses;
        let evacuation_changed = evacuation.is_some() && channel.evacuation != evacuation;
        if !(newly_retiring && channel.request.is_none() || evacuation_changed) {
            return;
        }
        let Some(worker) = self.scheduler.workers().get(key) else {
            return;
        };
        let fleet = worker.fleet_name.clone();
        let instance = Arc::clone(&worker.instance);
        let _ = self.scheduler.replace_instance(
            now,
            &fleet,
            &instance,
            reported_replacement(evacuation),
            &mut self.effects,
        );
        channel.evacuation = evacuation.or(channel.evacuation);
        self.drain_effects(now);
    }

    fn evacuate(&mut self, now: Now, key: WorkerKey, evacuation: WorkerEvacuation) {
        let Some(epoch) = self.retirement_epoch() else {
            return;
        };
        let Some(channel) = self.worker_outbound.get_mut(&key) else {
            return;
        };
        if channel.session_version.is_none()
            || channel
                .instance_proof
                .as_ref()
                .is_none_or(|(_, expiry)| *expiry <= now.wall)
            || channel.evacuation == Some(evacuation)
        {
            return;
        }
        let Some(worker) = self.scheduler.workers().get(key) else {
            return;
        };
        let fleet = worker.fleet_name.clone();
        let instance = Arc::clone(&worker.instance);
        if self
            .scheduler
            .replace_instance(
                now,
                &fleet,
                &instance,
                ReplacementReason::from(evacuation),
                &mut self.effects,
            )
            .is_ok()
        {
            channel.evacuation = Some(evacuation);
            let reason = match evacuation {
                WorkerEvacuation::SpotInterruption => proto::EvacuationReason::SpotInterruption,
            };
            self.send_to_worker(
                key,
                WorkerOutbound::EvacuationConfirmed(proto::EvacuationConfirmed {
                    reason: reason as i32,
                    epoch: epoch.get(),
                }),
                now,
            );
        }
        self.drain_effects(now);
    }

    fn retire_worker(
        &mut self,
        now: Now,
        worker_id: &WorkerId,
        incarnation: Timestamp,
    ) -> Option<WorkerRetirementApproval> {
        let epoch = self.retirement_epoch()?;
        let registry = self.scheduler.workers();
        let key = registry.lookup_id(worker_id)?;
        let worker = registry.get(key)?;
        let physical = registry.instance_state(worker.fleet, &worker.instance)?;
        let channel = self.worker_outbound.get_mut(&key)?;
        let (instance, expires) = channel.instance_proof.as_ref()?;
        if *expires <= now.wall
            || physical.generations.as_slice() != [key]
            || !worker.drain().is_draining()
            || worker.inflight_attempts != 0
        {
            return None;
        }
        let request = proto::Retirement {
            epoch: epoch.get(),
            incarnation: Some(timestamp_to_proto(incarnation)),
        };
        if channel.request.as_ref() != Some(&request) {
            channel.request = Some(request);
            channel.acknowledged = false;
            self.send_to_worker(key, WorkerOutbound::Retire(request), now);
            self.drain_effects(now);
            return None;
        }
        if !channel.acknowledged {
            return None;
        }
        Some(WorkerRetirementApproval {
            instance: instance.clone(),
            incarnation,
            epoch,
            session_version: channel.session_version?,
            evacuation: channel.evacuation,
        })
    }

    fn handle_client_batch(&mut self, first: ClientMsg) {
        self.handle_client_msg(first);
        let batch_limit = self.config.scheduler_batch.get();
        let mut processed = 1;
        while processed < batch_limit {
            match self.client_rx.try_recv() {
                Ok(msg) => {
                    self.handle_client_msg(msg);
                    processed += 1;
                }
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    self.client_closed = true;
                    break;
                }
            }
        }
    }

    fn handle_client_msg(&mut self, msg: ClientMsg) {
        let now = self.now();
        match msg {
            ClientMsg::OperationAttribution { id, reply } => {
                self.terminal_operations.expire(now.tick);
                let _ = reply.send(self.operation_attribution(id).cloned());
            }
            ClientMsg::Execute { spec, reply } => self.handle_execute(now, *spec, reply),
            ClientMsg::Watch {
                operation,
                origin,
                reply,
            } => {
                let watch = self.handle_watch(now, &operation, origin);
                let _ = reply.send(watch);
            }
            ClientMsg::Unwatch { operation, waiter } => {
                self.scheduler
                    .unwatch(now, operation, waiter.build, &mut self.effects);
                self.log_watcher_left(operation, waiter.origin.as_deref());
                self.drain_effects(now);
            }
            ClientMsg::Cancel { operation, reply } => {
                self.scheduler.cancel(now, operation, &mut self.effects);
                self.drain_effects(now);
                let _ = reply.send(());
            }
        }
    }

    fn handle_execute(
        &mut self,
        now: Now,
        spec: ExecuteSpec,
        reply: oneshot::Sender<Result<OperationWatch, ExecuteError>>,
    ) {
        let ExecuteSpec {
            request,
            caller,
            origin,
            inline,
            timeout,
        } = spec;
        let origin = origin.map(Arc::new);
        let id = match self.admit_operation_id(now.tick, &request.name) {
            Ok(id) => id,
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        };
        let platform = request.platform_properties.clone();
        let track_watcher = request.initial_watchers > 0;
        let build = request.build;
        match self.scheduler.admit(now, request, &mut self.effects) {
            Ok(admission) => {
                let key = admission.operation();
                let Some(op) = self.scheduler.operations().get(key) else {
                    self.drain_effects(now);
                    return;
                };
                let op_name = op.name.clone();
                let action_digest = op.action_digest;
                self.pending_audit.push_back(AuditContext {
                    caller,
                    operation: op_name.clone(),
                });
                let receiver = if let Some(tx) = self.op_watches.get(&key) {
                    tx.subscribe()
                } else {
                    let (tx, rx) = watch::channel(OperationWatchState::queued(op_name.clone()));
                    self.op_watches.insert(key, tx);
                    self.live_aliases.insert(id, key);
                    self.op_meta.insert(
                        key,
                        OperationShellMeta {
                            id,
                            platform,
                            origin: origin.clone(),
                            inline,
                            timeout,
                            attribution: Some(OperationAttribution {
                                name: op_name.clone(),
                                action_digest,
                                build: op.build,
                                target: op.target.clone(),
                                mnemonic: op.mnemonic.clone(),
                                queued_at: op.queued_since.wall,
                                completed_at: None,
                                attempts: VecDeque::new(),
                                discarded_attempts: 0,
                            }),
                            last_queued_log: now.tick,
                        },
                    );
                    rx
                };
                self.log_admission(key, &admission, origin.as_deref(), timeout);
                self.drain_effects(now);
                let watch = OperationWatch::new(
                    key,
                    op_name,
                    action_digest,
                    receiver,
                    self.client_tx.clone(),
                    Waiter { build, origin },
                    track_watcher,
                );
                let _ = reply.send(Ok(watch));
            }
            Err(err) => {
                if let ExecuteError::Admission(AdmissionError::Refused(refusal)) = &err {
                    self.admission_refusals
                        .add(1, &[KeyValue::new("reason", refusal.reason())]);
                }
                let _ = reply.send(Err(err));
            }
        }
    }

    fn admit_operation_id(
        &mut self,
        now: Tick,
        name: &OperationName,
    ) -> Result<OperationId, ExecuteError> {
        let id = name.id().ok_or(ExecuteError::InvalidOperationName)?;
        self.terminal_operations.expire(now);
        if self.live_aliases.contains_key(&id) || self.terminal_operations.get(id).is_some() {
            return Err(AdmissionError::Registry(AdmitError::DuplicateName).into());
        }
        Ok(id)
    }

    fn handle_watch(
        &mut self,
        now: Now,
        operation: &OperationName,
        origin: Option<Origin>,
    ) -> Option<OperationWatch> {
        if let Some(key) = self.scheduler.operations().lookup_name(operation)
            && let Some(tx) = self.op_watches.get(&key)
        {
            let action_digest = self.scheduler.operations().get(key)?.action_digest;
            let origin = origin.map(Arc::new);
            let build = origin.as_deref().map(|origin| origin.build.id());
            self.scheduler.watch(now, operation, build)?;
            return Some(OperationWatch::new(
                key,
                operation.clone(),
                action_digest,
                tx.subscribe(),
                self.client_tx.clone(),
                Waiter { build, origin },
                true,
            ));
        }
        self.terminal_operations.expire(now.tick);
        let (key, retained) = self.terminal_operations.get(operation.id()?)?;
        if &retained.attribution.name != operation {
            return None;
        }
        let state = retained
            .watch_state()
            .inspect_err(|error| {
                tracing::error!(%error, "failed to decode retained operation result");
            })
            .ok()?;
        let (_tx, rx) = watch::channel(state);
        Some(OperationWatch::new(
            key,
            operation.clone(),
            retained.attribution.action_digest,
            rx,
            self.client_tx.clone(),
            Waiter::default(),
            false,
        ))
    }

    fn operation_attribution(&self, id: OperationId) -> Option<&OperationAttribution> {
        self.live_aliases
            .get(&id)
            .copied()
            .and_then(|key| self.op_meta.get(&key))
            .and_then(|meta| meta.attribution.as_ref())
            .or_else(|| {
                self.terminal_operations
                    .get(id)
                    .map(|(_, entry)| &entry.attribution)
            })
    }

    fn observe_worker_completion(
        &mut self,
        now: Now,
        worker: WorkerKey,
        completed: &WorkerCompleted,
    ) {
        let Some(key) = self.scheduler.attempts().lookup_id(&completed.attempt_id) else {
            return;
        };
        let Some(attempt) = self
            .scheduler
            .attempts()
            .get(key)
            .filter(|attempt| attempt.worker == worker)
        else {
            return;
        };
        if !attempt.owns_operation()
            && !self
                .op_meta
                .get(&attempt.operation)
                .and_then(|meta| meta.attribution.as_ref())
                .or_else(|| self.terminal_operations.attribution(attempt.operation))
                .is_some_and(|operation| {
                    operation
                        .attempts
                        .iter()
                        .any(|record| record.id == attempt.id)
                })
        {
            return;
        }
        let Some(worker) = self
            .scheduler
            .workers()
            .get(worker)
            .map(|worker| worker.id.clone())
        else {
            return;
        };
        let accepted_at = attempt.accepted_at.map(|accepted| accepted.wall);
        let started_at = accepted_at.unwrap_or(attempt.dispatched_at.wall);
        let input_fetch = self
            .pending_completion
            .as_ref()
            .and_then(|payload| payload.input_fetch);
        let times = attempt.with_queue_phases(
            completion_phases(
                started_at,
                now.wall,
                completed.execution_timestamps,
                input_fetch,
            ),
            now.wall,
        );
        let outcome = completion_outcome(&completed.status, self.pending_completion.as_ref());
        self.record_attempt(
            attempt.operation,
            AttemptAttribution {
                id: completed.attempt_id.clone(),
                worker,
                dispatched_at: attempt.dispatched_at.wall,
                accepted_at,
                finished_at: now.wall,
                times,
                outcome,
                input_fetch,
                assigned: attempt.assigned,
                measured: attempt.measurement(),
                coresident_attempts: attempt.coresident_attempts(),
            },
        );
    }

    fn record_attempt(&mut self, operation: OperationKey, attempt: AttemptAttribution) {
        let Some(meta) = self.op_meta.get_mut(&operation) else {
            if let Some(attribution) = self.terminal_operations.attribution_mut(operation) {
                merge_attempt_telemetry(attribution, &attempt);
            }
            return;
        };
        let Some(attribution) = meta.attribution.as_mut() else {
            return;
        };
        if merge_attempt_telemetry(attribution, &attempt) {
            return;
        }
        operation_line!(
            Subject::new(meta.origin.as_deref(), attribution),
            "attempt_ended",
            "attempt ended",
            attempt = attempt.id.as_str(),
            worker = %attempt.worker,
            outcome = ?attempt.outcome,
            assigned_cpu_millicores = attempt.assigned.cpu_millicores,
            assigned_memory_bytes = attempt.assigned.memory.get(),
            peak_memory_bytes = attempt
                .measured
                .and_then(|measured| measured.peak_memory)
                .map(Bytes::get),
            cpu_mean_millicores = attempt
                .measured
                .and_then(|measured| measured.mean_cpu_millicores()),
            cpu_pressure_ms = attempt
                .measured
                .and_then(|measured| measured.cpu_pressure)
                .map(millis),
            io_pressure_ms = attempt
                .measured
                .and_then(|measured| measured.io_pressure)
                .map(millis),
            coresident_attempts = attempt.coresident_attempts,
            wall_ms = attempt.measured.map(|measured| millis(measured.wall_time)),
            oom_kills = attempt.measured.map(|measured| measured.oom_kills)
        );
        let limit = usize::try_from(self.scheduler.policy().actions.max_job_retries.get())
            .unwrap_or(usize::MAX)
            .saturating_add(1);
        if attribution.attempts.len() == limit {
            attribution.attempts.pop_front();
            attribution.discarded_attempts = attribution.discarded_attempts.saturating_add(1);
        }
        attribution.attempts.push_back(attempt);
    }

    fn drain_effects(&mut self, now: Now) {
        let mut batch = std::mem::take(&mut self.effect_scratch);
        while !self.effects.is_empty() {
            std::mem::swap(&mut self.effects, &mut batch);
            self.terminal_cleanup.clear();
            for effect in batch.drain() {
                self.apply_effect(now, effect);
            }
            // Completion observations in this batch still need the operation's origin.
            for op_key in self.terminal_cleanup.drain(..) {
                self.op_meta.remove(&op_key);
                self.scheduler.forget_terminal(op_key);
            }
            self.pending_completion = None;
            self.pending_audit.clear();
        }
        self.effect_scratch = batch;
        self.publish_pending(now.tick);
        self.capacity_mismatch.publish(self.scheduler.capacity());
        for (segment, counts) in self.scheduler.take_scan_counts() {
            for (outcome, count) in [("placed", counts.placed), ("blocked", counts.blocked)] {
                if count != 0 {
                    self.scan_entries.add(
                        count,
                        &[
                            KeyValue::new("segment", segment.as_str()),
                            KeyValue::new("outcome", outcome),
                        ],
                    );
                }
            }
        }
        let cpu_starved_samples = self.scheduler.take_cpu_starved_samples();
        if cpu_starved_samples != 0 {
            self.cpu_starved_samples.add(cpu_starved_samples, &[]);
        }
        let mut changed = false;
        for (tier, events) in self.scheduler.take_headroom_events() {
            for (result, count) in events.counts() {
                if count != 0 {
                    changed = true;
                    let tier = tier.as_str();
                    self.headroom_holds.add(
                        count,
                        &[KeyValue::new("tier", tier), KeyValue::new("result", result)],
                    );
                    tracing::info!(target: "gang::scheduler::headroom", tier, result, count, "headroom hold transitions");
                }
            }
        }
        if changed {
            self.record_headroom_metrics(now.tick);
        }
    }

    /// Publishes the queued actions to the gauges when they changed, and stops reporting them
    /// while dispatch is frozen for a handoff, when the queue belongs to the next controller.
    ///
    /// The counts and the oldest queued ticks are the queue's own incremental ones, so a change
    /// costs a fixed number of cells. A cell whose oldest action left is repaired with a walk
    /// of the queue at most once per metrics interval, and reports no age until then.
    fn publish_pending(&mut self, now: Tick) {
        if !self.scheduler.handoff().allows_dispatch() {
            self.pending_gauges.clear();
            self.pending_count_revision = None;
            self.pending_repair_due = None;
            return;
        }
        self.publish_pending_cells();
        if self.pending_repair_due.is_none() && self.scheduler.queue().pending_oldest_unknown() {
            let due = self
                .pending_repaired
                .map_or(now, |repaired| repaired + self.metrics_interval);
            if due <= now {
                self.repair_pending_oldest(now);
            } else {
                self.pending_repair_due = Some(due);
            }
        }
    }

    fn publish_pending_cells(&mut self) {
        let queue = self.scheduler.queue();
        let revision = queue.pending_count_revision();
        if self.pending_count_revision != Some(revision) {
            self.pending_count_revision = Some(revision);
            self.pending_gauges.publish(queue.pending_cells());
        }
    }

    fn repair_pending_oldest(&mut self, now: Tick) {
        self.pending_repair_due = None;
        if !self.scheduler.handoff().allows_dispatch() {
            return;
        }
        self.pending_repaired = Some(now);
        self.scheduler.repair_pending_oldest();
        self.publish_pending_cells();
    }

    fn record_headroom_metrics(&mut self, now: Tick) {
        let mut active = false;
        for (index, fleet) in self
            .scheduler
            .capacity()
            .current()
            .fleets()
            .iter()
            .enumerate()
        {
            for tier in gang_scheduler::PriorityTier::DISPATCH_ORDER {
                let mut held = 0_u64;
                let mut oldest = Duration::ZERO;
                for age in self.scheduler.queue().headroom_ages(index, tier, now) {
                    held += 1;
                    oldest = oldest.max(age);
                }
                active |= held != 0;
                let labels = [
                    KeyValue::new("fleet", fleet.name().to_owned()),
                    KeyValue::new("tier", tier.as_str()),
                ];
                self.headroom_workers.record(held, &labels);
                self.headroom_age.record(oldest.as_secs_f64(), &labels);
            }
        }
        self.next_headroom_sample = active.then(|| now + HEADROOM_SAMPLE_INTERVAL);
    }

    fn sample_queue_metrics(&mut self, now: Tick) {
        self.queue_metrics.sample(&self.scheduler);
        self.next_queue_sample = Some(now + SAMPLE_INTERVAL);
    }

    fn apply_effect(&mut self, now: Now, effect: Effect) {
        match effect {
            Effect::AssignWorker {
                worker,
                attempt_id,
                operation,
                cpu_weight,
                priority,
                guaranteed,
                assign_seq,
                reservation,
                deadline,
                deadline_wall,
                backfill,
                segment,
                ..
            } => {
                self.record_dispatch(
                    now,
                    Dispatch {
                        operation,
                        attempt_id: &attempt_id,
                        worker,
                        segment,
                        reservation,
                        guaranteed,
                        deadline,
                    },
                    backfill,
                );
                if let Some(assign) = self.build_assign(
                    &attempt_id,
                    operation,
                    AssignmentCpu {
                        weight: cpu_weight,
                        guaranteed,
                        priority,
                    },
                    assign_seq,
                    reservation,
                    deadline_wall,
                ) {
                    self.send_to_worker(worker, WorkerOutbound::Assign(Box::new(assign)), now);
                }
            }
            Effect::KillWorker {
                worker,
                attempt_id,
                reason,
                ..
            } => {
                let kill = proto::Kill {
                    attempt: attempt_id.to_string(),
                    reason: map_kill_reason(reason) as i32,
                };
                self.send_to_worker(worker, WorkerOutbound::Kill(kill), now);
            }
            Effect::SetWorkerDraining { worker, draining } => {
                self.send_to_worker(worker, WorkerOutbound::SetDraining(draining), now);
            }
            Effect::RehomeWorker { worker, reason } => self.rehome_worker(now, worker, reason),
            Effect::CloseWorker { worker } => {
                self.worker_outbound.remove(&worker);
            }
            Effect::NotifyWatchers { operation, event } => {
                self.apply_notification(now, operation, event);
            }
            Effect::QueueWaitEnded { .. }
            | Effect::PendingReason { .. }
            | Effect::ClientLessArmed { .. }
            | Effect::Requeued { .. } => self.apply_lifecycle_effect(now, &effect),
            Effect::AuditGateTier(audit) => {
                self.emit_gate_tier_audit(audit);
            }
            Effect::RecordObservation(obs) => self.record_observation(obs),
            Effect::RecordAttempt { operation, attempt } => self.record_attempt(operation, attempt),
            Effect::BackfillPreemptions { reason, count } => self
                .backfill_preemptions
                .add(count, &[KeyValue::new("reason", reason.as_str())]),
            Effect::BackfillFenceRefused { worker, error } => {
                self.backfill_fence_refused.add(1, &[]);
                tracing::error!(?worker, %error, "registered worker's fleet missing from replacement cordons; closing worker after speculative cleanup timeout");
            }
            Effect::BackfillWastedCpu(cpu) => self.backfill_wasted_cpu.add(cpu.as_secs_f64(), &[]),
            Effect::BackfillHeadStarted { wait, overrun } => {
                self.backfill_head_wait.record(wait.as_secs_f64(), &[]);
                self.backfill_head_overrun
                    .record(overrun.as_secs_f64(), &[]);
            }
        }
    }

    /// Tells a worker to reconnect elsewhere, treating a worker that cannot be told as lost.
    fn rehome_worker(&mut self, now: Now, worker: WorkerKey, reason: RehomeReason) {
        if let Some(tx) = self.worker_outbound.remove(&worker)
            && tx
                .outbound
                .try_send(WorkerOutbound::Rehome(reason))
                .is_err()
        {
            self.scheduler
                .on_worker_lost(now, worker, &mut self.effects);
        }
    }

    /// Applies the effects that tell the controller how an operation's lifecycle moved.
    fn apply_lifecycle_effect(&mut self, now: Now, effect: &Effect) {
        match *effect {
            Effect::QueueWaitEnded {
                operation,
                tier,
                fleet,
                elapsed,
                wait,
                end,
            } => self.end_queue_wait(operation, tier, fleet, elapsed, wait, end),
            Effect::PendingReason {
                operation,
                reason,
                holder,
            } => self.log_pending_reason(now, operation, reason, holder),
            Effect::ClientLessArmed { operation, timeout } => {
                self.log_client_less_armed(operation, timeout);
            }
            Effect::Requeued { operation, cause } => self.log_requeued(now.tick, operation, cause),
            _ => {}
        }
    }

    /// Delivers an operation update, first dropping the existence hints of blobs it found missing.
    fn apply_notification(&mut self, now: Now, operation: OperationKey, event: OperationUpdate) {
        if let OperationUpdate::Failed(gang_scheduler::TerminalFailure::MissingBlobs {
            digests,
            ..
        }) = &event
            && let Some(invalidate) = &self.invalidate_existence
        {
            invalidate(digests);
        }
        self.notify_watchers(now, operation, event);
    }

    /// Counts a dispatch by the scan segment that found it, and logs it.
    fn record_dispatch(
        &self,
        now: Now,
        dispatch: Dispatch<'_>,
        backfill: Option<gang_scheduler::BackfillKind>,
    ) {
        if let Some(fill) = backfill {
            self.record_backfill_assignment(fill);
        }
        self.dispatch_segments
            .add(1, &[KeyValue::new("segment", dispatch.segment.as_str())]);
        let Some(subject) = self.subject(dispatch.operation) else {
            return;
        };
        let worker = self
            .scheduler
            .workers()
            .get(dispatch.worker)
            .map_or("", |record| record.id.as_str());
        operation_line!(
            subject,
            "dispatched",
            "operation dispatched",
            attempt = dispatch.attempt_id.as_str(),
            worker,
            segment = dispatch.segment.as_str(),
            cpu_millicores = dispatch.reservation.cpu_millicores,
            memory_bytes = dispatch.reservation.memory.get(),
            disk_bytes = dispatch.reservation.disk.get(),
            guaranteed = dispatch.guaranteed,
            attempt_deadline_ms = millis(dispatch.deadline.saturating_duration_since(now.tick))
        );
    }

    fn record_backfill_assignment(&self, fill: gang_scheduler::BackfillKind) {
        let kind = match fill {
            gang_scheduler::BackfillKind::Extra => "extra",
            gang_scheduler::BackfillKind::Speculative { .. } => "speculative",
        };
        self.backfill_assignments
            .add(1, &[KeyValue::new("kind", kind)]);
    }

    fn build_assign(
        &self,
        attempt_id: &AttemptId,
        operation: OperationKey,
        cpu: AssignmentCpu,
        assign_seq: u64,
        reservation: ActionResources,
        deadline_wall: Timestamp,
    ) -> Option<proto::Assign> {
        let op = self.scheduler.operations().get(operation)?;
        let meta = self.op_meta.get(&operation);
        let (action, command) = select_inline_payload(
            meta.and_then(|m| m.inline.as_ref()),
            self.config.assign_inline_max,
        );
        let mut platform: HashMap<String, String> = meta.map_or_else(HashMap::new, |m| {
            m.platform
                .iter()
                .filter(|(k, v)| !gang_types::Capability::is_unrequested(k, v))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        });
        if reservation.memory.get() > 0 {
            platform.insert(
                gang_types::property::MEMORY_KB.to_owned(),
                reservation.memory.get().div_ceil(1024).to_string(),
            );
        }
        if reservation.disk.get() > 0 {
            platform.insert(
                gang_types::property::DISK_KB.to_owned(),
                reservation.disk.get().div_ceil(1024).to_string(),
            );
        }
        if reservation.cpu_millicores > 0 {
            platform.insert(
                gang_types::property::CPU_MILLICORES.to_owned(),
                reservation.cpu_millicores.to_string(),
            );
        }
        let timeout = meta.and_then(|m| m.timeout).map(duration_to_proto);
        Some(proto::Assign {
            attempt: attempt_id.to_string(),
            operation: op.name.as_str().to_owned(),
            action_digest: gang_reapi::to_proto(&op.action_digest).ok(),
            action,
            command,
            platform,
            reservation: Some(proto::Resources {
                cpu_millicores: reservation.cpu_millicores,
                memory_bytes: reservation.memory.get(),
                disk_bytes: reservation.disk.get(),
            }),
            attempt_deadline: Some(timestamp_to_proto(deadline_wall)),
            timeout,
            target: op
                .target
                .as_ref()
                .map_or_else(String::new, |t| t.as_str().to_owned()),
            mnemonic: op
                .mnemonic
                .as_ref()
                .map_or_else(String::new, |m| m.as_str().to_owned()),
            skip_cache_lookup: op.skip_cache_lookup,
            do_not_cache: op.do_not_cache,
            cpu_weight: cpu.weight.get(),
            guaranteed: cpu.guaranteed,
            priority: Some(cpu.priority),
            assign_seq,
        })
    }

    fn send_to_worker(&mut self, worker: WorkerKey, msg: WorkerOutbound, now: Now) {
        let evict_reason = match self.worker_outbound.get(&worker) {
            Some(channel) => match channel.outbound.try_send(msg) {
                Ok(()) => return,
                Err(mpsc::error::TrySendError::Full(_)) => Some("outbound channel full"),
                Err(mpsc::error::TrySendError::Closed(_)) => Some("outbound channel closed"),
            },
            None => Some("outbound channel missing"),
        };
        if let Some(reason) = evict_reason {
            tracing::warn!(
                worker_index = worker.index(),
                worker_generation = worker.generation(),
                reason,
                "evicting stalled or disconnected worker"
            );
            self.worker_outbound.remove(&worker);
            self.scheduler
                .on_worker_lost(now, worker, &mut self.effects);
        }
    }

    fn notify_watchers(&mut self, now: Now, operation: OperationKey, event: OperationUpdate) {
        let ended = Ended::of(&event);
        let mut result = if matches!(event, OperationUpdate::Completed) {
            self.pending_completion
                .as_mut()
                .and_then(|payload| payload.result.take())
        } else {
            None
        };
        if let Some(action_result) = result.as_mut()
            && let Some(exec_meta) = action_result.execution_metadata.as_mut()
            && exec_meta.queued_timestamp.is_none()
            && let Some(attribution) = self
                .op_meta
                .get(&operation)
                .and_then(|meta| meta.attribution.as_ref())
        {
            exec_meta.queued_timestamp = Some(timestamp_to_proto(attribution.queued_at));
        }

        if let Some(ended) = ended {
            self.log_operation_finished(now, operation, ended, &event);
            self.terminal_cleanup.push(operation);
            if let Some(tx) = self.op_watches.remove(&operation) {
                let op_name = tx.borrow().operation.clone();
                let state = OperationWatchState {
                    operation: op_name.clone(),
                    update: event,
                    result,
                };
                if tx.receiver_count() > 0 {
                    tx.send_replace(state.clone());
                }
                if let Some((id, mut attribution)) = self
                    .op_meta
                    .get_mut(&operation)
                    .and_then(|meta| Some((meta.id, meta.attribution.take()?)))
                {
                    attribution.completed_at = Some(now.wall);
                    self.live_aliases.remove(&id);
                    self.terminal_operations
                        .insert(now.tick, operation, id, attribution, state);
                }
            }
        } else if let Some(tx) = self.op_watches.get(&operation) {
            let current = tx.borrow();
            if current.update == event {
                return;
            }
            let op_name = current.operation.clone();
            drop(current);
            tx.send_replace(OperationWatchState {
                operation: op_name,
                update: event,
                result,
            });
        }
    }

    /// Reports the end of an operation's wait in the queue to the queue metrics and the build
    /// sink, and logs it with the build's invocation, so a slow or abandoned action can be traced
    /// to its Bazel invocation.
    fn end_queue_wait(
        &self,
        operation: OperationKey,
        tier: gang_scheduler::PriorityTier,
        fleet: Option<usize>,
        elapsed: Duration,
        wait: Option<Phase>,
        end: QueueEnd,
    ) {
        if let Some(fleet) = fleet {
            self.queue_metrics.record_wait(fleet, tier, elapsed);
        }
        let Some(meta) = self.op_meta.get(&operation) else {
            return;
        };
        let Some(attribution) = meta.attribution.as_ref() else {
            return;
        };
        operation_line!(
            Subject::new(meta.origin.as_deref(), attribution),
            "left_queue",
            "operation left the queue",
            end = end.as_str(),
            queued_ms = millis(elapsed)
        );
        if let (Some(sink), Some(origin), Some(wait)) =
            (&self.observations, meta.origin.as_ref(), wait)
        {
            sink.record(Observation::Queued(Queued {
                origin: Arc::clone(origin),
                digest: attribution.action_digest,
                wait,
                end,
            }));
        }
    }

    /// Logs how an operation ended: its status and, for a failure, its kind, the exit code of a
    /// completion and who cancelled a cancellation, with the attempts it took.
    fn log_operation_finished(
        &self,
        now: Now,
        operation: OperationKey,
        ended: Ended,
        update: &OperationUpdate,
    ) {
        let Some(subject) = self.subject(operation) else {
            return;
        };
        let (status, kind) = terminal_status(update);
        let exit_code = matches!(update, OperationUpdate::Completed)
            .then(|| {
                self.pending_completion
                    .as_ref()
                    .map(|payload| payload.exit_code)
            })
            .flatten();
        let cause = match update {
            OperationUpdate::Cancelled(cause) => Some(cause.as_str()),
            _ => None,
        };
        let attribution = subject.attribution;
        operation_line!(
            subject,
            "finished",
            "operation finished",
            outcome = ended.as_str(),
            status,
            kind,
            exit_code,
            cause,
            attempt = attribution
                .attempts
                .back()
                .map_or("", |attempt| attempt.id.as_str()),
            attempts = u64::try_from(attribution.attempts.len())
                .unwrap_or(u64::MAX)
                .saturating_add(attribution.discarded_attempts),
            elapsed_ms = millis(now.wall.saturating_duration_since(attribution.queued_at))
        );
    }

    fn subject(&self, operation: OperationKey) -> Option<Subject<'_>> {
        let meta = self.op_meta.get(&operation)?;
        Some(Subject::new(
            meta.origin.as_deref(),
            meta.attribution.as_ref()?,
        ))
    }

    /// Logs an operation admitted by an `Execute`, or the `Execute` that joined a live one.
    fn log_admission(
        &self,
        operation: OperationKey,
        admission: &Admission,
        origin: Option<&Origin>,
        timeout: Option<Duration>,
    ) {
        let (Some(op), Some(subject)) = (
            self.scheduler.operations().get(operation),
            self.subject(operation),
        ) else {
            return;
        };
        if let Admission::Joined { joiner, .. } = admission {
            operation_line!(
                subject,
                "joined",
                "execute joined a live operation",
                joiner = %joiner,
                joiner_invocation = invocation(origin),
                watchers = op.watchers.count()
            );
            return;
        }
        let floors = self.scheduler.client_floors(operation);
        let learned = op.learned_reservation;
        operation_line!(
            subject,
            "admitted",
            "operation admitted",
            tier = qos_tier(op.priority),
            priority = op.priority,
            candidates = %FleetNames {
                fleets: op.candidates,
                catalog: self.scheduler.capacity().current().fleets(),
            },
            cpu_millicores = op.reservation.cpu_millicores,
            memory_bytes = op.reservation.memory.get(),
            disk_bytes = op.reservation.disk.get(),
            learned_cpu_millicores = learned.map(|learned| learned.cpu_millicores),
            learned_memory_bytes = learned.map(|learned| learned.memory.get()),
            learned_disk_bytes = learned.map(|learned| learned.disk.get()),
            floor_cpu_millicores = floors.and_then(|floors| floors.cpu_millicores),
            floor_memory_kb = floors.and_then(|floors| floors.memory_kb),
            floor_disk_kb = floors.and_then(|floors| floors.disk_kb),
            timeout_ms = timeout.map(millis)
        );
    }

    fn mark_queued_log(&mut self, operation: OperationKey, now: Tick) {
        if let Some(meta) = self.op_meta.get_mut(&operation) {
            meta.last_queued_log = now;
        }
    }

    /// Logs that a scan recorded a different reason class for why `operation` could not be
    /// placed.
    fn log_pending_reason(
        &mut self,
        now: Now,
        operation: OperationKey,
        reason: &'static str,
        holder: Option<OperationKey>,
    ) {
        let operations = self.scheduler.operations();
        let (Some(op), Some(subject)) = (operations.get(operation), self.subject(operation)) else {
            return;
        };
        let holder = holder
            .and_then(|holder| operations.get(holder))
            .map(|holder| holder.name.as_str());
        operation_line!(
            subject,
            "pending",
            "operation cannot be placed",
            reason,
            holder,
            queued_age_ms = millis(now.tick.saturating_duration_since(op.queued_at.tick)),
            tier = qos_tier(op.priority)
        );
        self.mark_queued_log(operation, now.tick);
    }

    /// Logs a queue entry that is not the first: why the operation returned to the queue and the
    /// reservation it asks for now.
    fn log_requeued(&mut self, now: Tick, operation: OperationKey, cause: RequeueCause) {
        let (Some(op), Some(subject)) = (
            self.scheduler.operations().get(operation),
            self.subject(operation),
        ) else {
            return;
        };
        operation_line!(
            subject,
            "requeued",
            "operation queued again",
            cause = cause.as_str(),
            cpu_millicores = op.reservation.cpu_millicores,
            memory_bytes = op.reservation.memory.get(),
            disk_bytes = op.reservation.disk.get()
        );
        self.mark_queued_log(operation, now);
    }

    fn log_client_less_armed(&self, operation: OperationKey, timeout: Duration) {
        if let Some(subject) = self.subject(operation) {
            operation_line!(
                subject,
                "client_less_armed",
                "nobody watches the operation",
                timeout_ms = millis(timeout)
            );
        }
    }

    /// Logs a client that stopped watching a live operation, with who it was and how many remain.
    fn log_watcher_left(&self, operation: OperationKey, waiter: Option<&Origin>) {
        let (Some(op), Some(subject)) = (
            self.scheduler
                .operations()
                .get(operation)
                .filter(|op| !op.stage.is_terminal()),
            self.subject(operation),
        ) else {
            return;
        };
        let release = if self.handoff.as_ref().is_some_and(HandOff::is_begun) {
            "handoff"
        } else {
            "client"
        };
        operation_line!(
            subject,
            "watcher_left",
            "a client stopped watching",
            waiter = invocation(waiter),
            release,
            watchers = op.watchers.count()
        );
    }

    /// When the next sweep for operations that have logged nothing for an interval is due:
    /// derived from the last sweep, so it is armed again as soon as anything is queued, and
    /// paused while dispatch is frozen for a handoff, when the queue belongs to the next
    /// controller. An operation's first line comes one to two intervals after its last.
    fn next_queued_sweep(&self) -> Option<Tick> {
        (self.scheduler.handoff().allows_dispatch() && !self.scheduler.queue().is_empty())
            .then(|| self.last_queued_sweep + self.queued_log_interval)
    }

    /// Logs every queued operation that has logged nothing for a whole interval, so one that
    /// never moves stays visible.
    fn log_still_queued(&mut self, now: Tick) {
        self.last_queued_sweep = now;
        let mut queued = std::mem::take(&mut self.queued_scratch);
        queued.clear();
        queued.extend(self.scheduler.queue().global_iter().map(|entry| entry.key));
        for &operation in &queued {
            let due = self.op_meta.get(&operation).is_some_and(|meta| {
                now.saturating_duration_since(meta.last_queued_log) >= self.queued_log_interval
            });
            if !due {
                continue;
            }
            let operations = self.scheduler.operations();
            let queue = self.scheduler.queue();
            let (Some(op), Some(subject)) = (operations.get(operation), self.subject(operation))
            else {
                continue;
            };
            let holder = queue
                .pending_holder(op)
                .and_then(|holder| operations.get(holder))
                .map(|holder| holder.name.as_str());
            operation_line!(
                subject,
                "still_queued",
                "operation still queued",
                reason = queue.pending_reason(op).unwrap_or("not_yet_inspected"),
                holder,
                queued_age_ms = millis(now.saturating_duration_since(op.queued_at.tick)),
                tier = qos_tier(op.priority)
            );
            self.mark_queued_log(operation, now);
        }
        self.queued_scratch = queued;
    }

    fn emit_gate_tier_audit(&mut self, audit: GateAudit) {
        let context = self.pending_audit.pop_front();
        let (provider, principal, operation) = match &context {
            Some(ctx) => (
                ctx.caller
                    .as_ref()
                    .map_or("anonymous", |id| id.provider.as_str()),
                ctx.caller
                    .as_ref()
                    .map_or("anonymous", |id| id.principal.as_str()),
                ctx.operation.as_str(),
            ),
            None => ("anonymous", "anonymous", ""),
        };
        tracing::info!(
            target: "gang::audit::gate_tier",
            provider,
            principal,
            priority = audit.priority,
            operation,
            "admitted gate-tier execution request"
        );
    }

    fn record_observation(&self, obs: CompletedObservation) {
        let Some(sink) = &self.observations else {
            return;
        };
        let Some(origin) = self
            .op_meta
            .get(&obs.operation)
            .and_then(|meta| meta.origin.clone())
        else {
            return;
        };
        let (exit_code, error) = self
            .pending_completion
            .as_ref()
            .map_or((0, false), |p| (p.exit_code, p.error));
        let times = ExecutionTimes {
            queued: Phase::reported(obs.queued_at, obs.started_at),
            input_fetch: obs
                .execution_timestamps
                .and_then(|(exec_start, _)| Phase::reported(obs.started_at, exec_start)),
            executing: obs
                .execution_timestamps
                .and_then(|(exec_start, exec_end)| Phase::reported(exec_start, exec_end)),
            output_upload: obs
                .execution_timestamps
                .and_then(|(_, exec_end)| Phase::reported(exec_end, obs.completed_at)),
            whole: Phase::reported(obs.queued_at, obs.completed_at),
        };
        sink.record(Observation::Executed(ObservedExecuted {
            origin,
            digest: obs.action_digest.to_string(),
            worker: Some(obs.worker_id),
            exit_code,
            error,
            times,
        }));
    }
}

/// The dispatch that ends an operation's wait in the queue.
#[derive(Clone, Copy)]
struct Dispatch<'a> {
    operation: OperationKey,
    attempt_id: &'a AttemptId,
    worker: WorkerKey,
    segment: ScanSegment,
    reservation: ActionResources,
    guaranteed: bool,
    deadline: Tick,
}

/// How an operation ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    Completed,
    Failed,
    Cancelled,
}

impl Ended {
    /// The ending a terminal update reports, `None` for an update that leaves it running or queued.
    const fn of(event: &OperationUpdate) -> Option<Self> {
        match event {
            OperationUpdate::Completed => Some(Self::Completed),
            OperationUpdate::Failed(_) => Some(Self::Failed),
            OperationUpdate::Cancelled(_) => Some(Self::Cancelled),
            OperationUpdate::Queued
            | OperationUpdate::Preempted
            | OperationUpdate::Executing { .. } => None,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

const fn qos_tier(priority: i32) -> &'static str {
    gang_scheduler::PriorityTier::from_priority(priority).as_str()
}

/// The status code and, for a failure, the failure kind of a terminal update, for its log line.
fn terminal_status(update: &OperationUpdate) -> (&'static str, Option<&'static str>) {
    match update {
        OperationUpdate::Failed(failure) => (
            terminal_failure_code(failure).as_str_name(),
            Some(failure.kind()),
        ),
        OperationUpdate::Completed => (RpcCode::Ok.as_str_name(), None),
        _ => (RpcCode::Cancelled.as_str_name(), None),
    }
}

fn merge_attempt_telemetry(
    attribution: &mut OperationAttribution,
    attempt: &AttemptAttribution,
) -> bool {
    let Some(record) = attribution
        .attempts
        .iter_mut()
        .find(|record| record.id == attempt.id)
    else {
        return false;
    };
    record.times.input_fetch = attempt.times.input_fetch.or(record.times.input_fetch);
    record.times.executing = attempt.times.executing.or(record.times.executing);
    record.times.output_upload = attempt.times.output_upload.or(record.times.output_upload);
    record.input_fetch = attempt.input_fetch.or(record.input_fetch);
    true
}

fn completion_phases(
    started_at: Timestamp,
    finished_at: Timestamp,
    execution: Option<(Timestamp, Timestamp)>,
    input_fetch: Option<InputHydration>,
) -> ExecutionTimes {
    let input_fetch = input_fetch
        .and_then(|stats| {
            Phase::reported(
                started_at,
                (started_at + Duration::from_millis(stats.elapsed_millis)).min(finished_at),
            )
        })
        .or_else(|| execution.and_then(|(start, _)| Phase::reported(started_at, start)));
    ExecutionTimes {
        queued: None,
        input_fetch,
        executing: execution.and_then(|(start, end)| Phase::reported(start, end)),
        output_upload: execution.and_then(|(_, end)| Phase::reported(end, finished_at)),
        whole: None,
    }
}

fn completion_outcome(
    status: &CompletionStatus,
    payload: Option<&CompletionPayload>,
) -> AttemptOutcome {
    let code = match status {
        CompletionStatus::Ok => {
            let Some(code) = payload.and_then(|payload| payload.execution_error_code) else {
                return AttemptOutcome::ExitCode(payload.map_or(0, |payload| payload.exit_code));
            };
            code
        }
        CompletionStatus::ScratchQuota(_) => return AttemptOutcome::ResourceLimit,
        CompletionStatus::Failed(failure) | CompletionStatus::MissingBlobs { failure, .. } => {
            worker_failure_rpc_code(failure.code)
        }
    };
    match RpcCode::try_from(code).unwrap_or(RpcCode::Unknown) {
        RpcCode::DeadlineExceeded => AttemptOutcome::Deadline,
        RpcCode::Cancelled => AttemptOutcome::Cancelled,
        code => AttemptOutcome::Infrastructure(code as i32),
    }
}

#[cfg(test)]
pub(crate) fn test_operation_name(label: &str) -> OperationName {
    let name = OperationName::try_new(label).expect("operation label");
    if name.id().is_some() {
        return name;
    }
    let (parent, _) = label.rsplit_once('/').expect("operation collection");
    let digest = Digest::from_bytes(label.as_bytes());
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest.hash()[..16]);
    let id = OperationId::from_random_bytes(bytes);
    OperationName::try_new(format!("{parent}/{id}")).expect("operation name")
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Poll, Waker};

    use super::*;
    use gang_clock::TestClock;
    use gang_scheduler::{Learned, SchedulerPolicy, WorkerFailure, WorkerFailureCode};
    use gang_types::{
        Digest, FleetActionPolicy, FleetCatalog, FleetName, FleetProperties, Isa, Resources,
        SourceId, property,
    };
    use opentelemetry::metrics::SyncInstrument;

    use crate::queue_metrics::probe::{Probe, Waits};
    use gang_scheduler::{HigherTierCpuLoad, TierCpuLoad, WorkerLoadSnapshot};

    fn actor() -> (
        ControllerActor<TestClock>,
        mpsc::Sender<ControlMsg>,
        mpsc::Sender<WorkerMsg>,
    ) {
        actor_with_policy(SchedulerPolicy {
            client_action_timeout: Duration::from_secs(15),
            ..SchedulerPolicy::default()
        })
    }

    fn actor_with_policy(
        policy: SchedulerPolicy,
    ) -> (
        ControllerActor<TestClock>,
        mpsc::Sender<ControlMsg>,
        mpsc::Sender<WorkerMsg>,
    ) {
        actor_with_fleets(policy, &[("small", Isa::X86_64)])
    }

    fn actor_with_fleets(
        policy: SchedulerPolicy,
        fleets: &[(&str, Isa)],
    ) -> (
        ControllerActor<TestClock>,
        mpsc::Sender<ControlMsg>,
        mpsc::Sender<WorkerMsg>,
    ) {
        let catalog = FleetCatalog::try_new(
            fleets
                .iter()
                .map(|(name, isa)| {
                    FleetProperties::new(
                        &FleetName::try_new(*name).expect("fleet"),
                        *isa,
                        &"bwrap",
                        &"host:test".parse().expect("environment"),
                        Resources {
                            vcpus: 8,
                            memory: Bytes::gib(8),
                            disk: Bytes::gib(100),
                        },
                        &FleetActionPolicy::default(),
                        std::iter::empty(),
                    )
                })
                .collect(),
        )
        .expect("catalog");
        let learned =
            Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("learned");
        let scheduler = Scheduler::new(policy, &catalog, learned).expect("scheduler");
        let (control_tx, control_rx) = mpsc::channel(64);
        let (worker_tx, worker_rx) = mpsc::channel(64);
        let (client_tx, client_rx) = mpsc::channel(64);
        let actor = ControllerActor::new(
            scheduler,
            Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000))),
            ActorConfig {
                scheduler_batch: NonZeroUsize::new(2).expect("batch"),
                ..ActorConfig::default()
            },
            test_runtime(),
            ActorInboxes {
                control_rx,
                worker_rx,
                client_rx,
                client_tx,
            },
        );
        (actor, control_tx, worker_tx)
    }

    fn execute(actor: &mut ControllerActor<TestClock>, name: &str) -> OperationWatch {
        try_execute(actor, name, 0).expect("admitted")
    }

    fn try_execute(
        actor: &mut ControllerActor<TestClock>,
        name: &str,
        priority: i32,
    ) -> Result<OperationWatch, ExecuteError> {
        submit(actor, execute_spec(name, priority))
    }

    fn execute_spec(name: &str, priority: i32) -> ExecuteSpec {
        let request = AdmissionRequest {
            name: test_operation_name(name),
            action_digest: Digest::from_bytes(name.as_bytes()),
            command_digest: "command".to_owned(),
            platform_properties: [
                (property::ISA.to_owned(), "x86-64".to_owned()),
                (
                    property::ACTION_ENVIRONMENT.to_owned(),
                    "host:test".to_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            skip_cache_lookup: true,
            do_not_cache: true,
            source: SourceId::from_identity_str("test:client"),
            build: None,
            target: None,
            mnemonic: None,
            priority,
            initial_watchers: 0,
        };
        let mut spec = ExecuteSpec::new(request);
        spec.inline = Some(InlineActionPayload {
            action: RawBytes::from_static(b"action"),
            command: RawBytes::from_static(b"command"),
        });
        spec
    }

    fn submit(
        actor: &mut ControllerActor<TestClock>,
        spec: ExecuteSpec,
    ) -> Result<OperationWatch, ExecuteError> {
        let (reply, mut receiver) = oneshot::channel();
        actor.handle_client_msg(ClientMsg::Execute {
            spec: Box::new(spec),
            reply,
        });
        receiver.try_recv().expect("reply")
    }

    fn attribution<'a>(
        actor: &'a ControllerActor<TestClock>,
        name: &OperationName,
    ) -> Option<&'a OperationAttribution> {
        actor.operation_attribution(name.id().expect("operation id"))
    }

    #[test]
    fn clientless_queued_expiration_releases_shell_metadata() {
        let (mut actor, _control_tx, _worker_tx) = actor();
        let watch = execute(&mut actor, "operations/expired");
        let key = watch.key();
        assert!(actor.op_meta.get(&key).expect("metadata").inline.is_some());
        assert!(actor.op_watches.contains_key(&key));
        drop(watch);
        actor.clock.advance(Duration::from_secs(15));
        actor.advance_due_timers(actor.now());
        assert!(
            !actor.op_watches.contains_key(&key),
            "expiration must release watch sender"
        );
        assert!(
            !actor.op_meta.contains_key(&key),
            "expiration must release inline protos"
        );
        let replay = actor
            .handle_watch(
                actor.now(),
                &test_operation_name("operations/expired"),
                None,
            )
            .expect("retained cancellation");
        assert_eq!(
            replay.current().update,
            OperationUpdate::Cancelled(gang_scheduler::CancelCause::ClientLessExpiry)
        );
    }

    #[test]
    fn terminal_replay_expires_without_evicting_a_live_operation() {
        let (mut actor, _control_tx, _worker_tx) = actor();
        let metrics = actor.terminal_operations.metrics_probe();
        let terminal = execute(&mut actor, "operations/terminal");
        actor
            .scheduler
            .cancel(actor.now(), terminal.key(), &mut actor.effects);
        actor.drain_effects(actor.now());
        let live = execute(&mut actor, "operations/live");
        let live_watch = actor
            .handle_watch(actor.now(), live.name(), None)
            .expect("live subscription");
        let after_old_window = Duration::from_secs(61);
        actor.clock.advance(after_old_window);
        actor.advance_due_timers(actor.now());
        assert!(
            actor
                .handle_watch(actor.now(), terminal.name(), None)
                .is_some()
        );
        assert!(attribution(&actor, terminal.name()).is_some());
        actor.clock.advance(
            actor
                .scheduler
                .policy()
                .actions
                .retain_completed_for
                .get()
                .saturating_sub(after_old_window),
        );
        actor.advance_due_timers(actor.now());

        assert!(
            actor
                .handle_watch(actor.now(), terminal.name(), None)
                .is_none()
        );
        assert!(attribution(&actor, terminal.name()).is_none());
        assert_eq!(live_watch.current().update, OperationUpdate::Queued);
        assert!(attribution(&actor, live.name()).is_some());
        assert_eq!(metrics.evictions("expired"), 1);
        assert_eq!(metrics.bytes(), 0);
    }

    #[test]
    fn terminal_replay_and_attribution_share_budget_eviction() {
        let (mut actor, _control_tx, _worker_tx) = actor();
        let sample_metrics = actor.terminal_operations.metrics_probe();
        let sample = execute(&mut actor, "operations/sample");
        actor
            .scheduler
            .cancel(actor.now(), sample.key(), &mut actor.effects);
        actor.drain_effects(actor.now());
        let budget = 2 * sample_metrics.bytes();
        actor.terminal_operations = RetainedOperations::new(budget, Duration::from_hours(1));
        let metrics = actor.terminal_operations.metrics_probe();
        for name in [
            "operations/first1",
            "operations/second",
            "operations/third3",
        ] {
            let watch = execute(&mut actor, name);
            actor
                .scheduler
                .cancel(actor.now(), watch.key(), &mut actor.effects);
            actor.drain_effects(actor.now());
            assert_eq!(
                watch.current().update,
                OperationUpdate::Cancelled(gang_scheduler::CancelCause::Client)
            );
            assert!(!actor.op_watches.contains_key(&watch.key()));
            assert!(!actor.op_meta.contains_key(&watch.key()));
        }
        assert_eq!(metrics.bytes(), budget);
        let evicted = test_operation_name("operations/first1");
        assert!(actor.handle_watch(actor.now(), &evicted, None).is_none());
        assert!(attribution(&actor, &evicted).is_none());
        assert_eq!(metrics.evictions("budget"), 1);
        for name in ["operations/second", "operations/third3"] {
            let watch = actor
                .handle_watch(actor.now(), &test_operation_name(name), None)
                .expect("retained operation");
            assert_eq!(
                watch.current().update,
                OperationUpdate::Cancelled(gang_scheduler::CancelCause::Client)
            );
            assert!(attribution(&actor, watch.name()).is_some());
        }
    }

    #[test]
    fn oversized_retry_failure_is_not_retained_or_allowed_to_evict_other_operations() {
        let (mut actor, _control_tx, _worker_tx) = actor();
        let sample_metrics = actor.terminal_operations.metrics_probe();
        let sample = execute(&mut actor, "operations/sample");
        actor
            .scheduler
            .cancel(actor.now(), sample.key(), &mut actor.effects);
        actor.drain_effects(actor.now());
        let budget = 2 * sample_metrics.bytes();
        actor.terminal_operations = RetainedOperations::new(budget, Duration::from_hours(1));
        let metrics = actor.terminal_operations.metrics_probe();

        let retained = execute(&mut actor, "operations/normal");
        actor
            .scheduler
            .cancel(actor.now(), retained.key(), &mut actor.effects);
        actor.drain_effects(actor.now());
        let before = metrics.bytes();

        let oversized = execute(&mut actor, "operations/failed");
        let failure = OperationUpdate::Failed(gang_scheduler::TerminalFailure::Worker(Arc::new(
            gang_scheduler::WorkerFailure {
                code: gang_scheduler::WorkerFailureCode::Retryable(14),
                message: "worker retries exhausted".to_owned(),
                details: vec![gang_scheduler::WorkerFailureDetail {
                    type_url: <gang_reapi::google::rpc::DebugInfo as prost::Name>::type_url(),
                    value: vec![0; budget + 1],
                }],
            },
        )));
        actor.notify_watchers(actor.now(), oversized.key(), failure.clone());

        assert_eq!(oversized.current().update, failure);
        assert!(
            actor
                .handle_watch(actor.now(), oversized.name(), None)
                .is_none()
        );
        assert!(attribution(&actor, oversized.name()).is_none());
        assert!(
            actor
                .handle_watch(actor.now(), retained.name(), None)
                .is_some()
        );
        assert!(attribution(&actor, retained.name()).is_some());
        assert_eq!(metrics.bytes(), before);
        assert!(metrics.bytes() <= budget);
        assert_eq!(metrics.evictions("refused"), 1);
        assert_eq!(metrics.evictions("budget"), 0);
    }

    #[test]
    fn uuid_collision_is_rejected_across_instance_prefixes_while_retained() {
        let (mut actor, _control_tx, _worker_tx) = actor();
        let watch = execute(&mut actor, "operations/reused");
        let alias = format!("instance/{}", watch.name());
        assert!(matches!(
            try_execute(&mut actor, &alias, 0),
            Err(ExecuteError::Admission(AdmissionError::Registry(
                AdmitError::DuplicateName
            )))
        ));
        actor
            .scheduler
            .cancel(actor.now(), watch.key(), &mut actor.effects);
        actor.drain_effects(actor.now());
        assert!(matches!(
            try_execute(&mut actor, &alias, 0),
            Err(ExecuteError::Admission(AdmissionError::Registry(
                AdmitError::DuplicateName
            )))
        ));
        actor.clock.advance(Duration::from_hours(1));
        assert!(try_execute(&mut actor, &alias, 0).is_ok());
    }

    fn register_worker(actor: &mut ControllerActor<TestClock>, generation: u8) -> RegisteredWorker {
        register_candidate(actor, generation, false, None)
    }

    fn registration(
        actor: &ControllerActor<TestClock>,
        instance: InstanceId,
        generation: u8,
    ) -> WorkerRegistration {
        WorkerRegistration {
            effective_max_inflight: None,
            instance: Arc::new(instance),
            instance_type: None,
            fleet: FleetName::try_new("small").expect("fleet"),
            gang_version: actor.scheduler.policy().expected_gang_version.clone(),
            properties: BTreeMap::new(),
            capacity: ActionResources {
                cpu_millicores: 8_000,
                memory: Bytes::gib(8),
                disk: Bytes::gib(100),
            },
            ceilings: ActionResources {
                cpu_millicores: 8_000,
                memory: Bytes::gib(8),
                disk: Bytes::gib(100),
            },
            max_inflight: None,
            single_use: false,
            environment: Some("host:test".parse().expect("environment")),
            uuid_bytes: [generation; 16],
        }
    }

    fn active_retirement_epoch(actor: &mut ControllerActor<TestClock>) -> gang_spi::Keeper {
        let (fence, keeper) = Fence::lease(actor.clock.clone(), NonZeroDuration::from_secs(1));
        keeper.bind_epoch(LeaseEpoch::new(7));
        keeper.extend_to(actor.clock.monotonic() + Duration::from_mins(1));
        actor.retirement_fence = Some(fence);
        keeper
    }

    fn register_for_retirement(
        actor: &mut ControllerActor<TestClock>,
        generation: u8,
        bound: bool,
        admission: Option<proto::AdmissionState>,
    ) -> RegisteredWorker {
        let arn =
            Ec2InstanceArn::try_from("arn:aws:ec2:us-east-1:123456789012:instance/i-1234abcd")
                .expect("ARN");
        let registration = registration(actor, arn.instance().clone(), generation);
        let (reply, mut receiver) = oneshot::channel();
        actor.handle_worker_msg(WorkerMsg::Register {
            registration: Box::new(registration),
            admission,
            instance_proof: bound.then_some((arn, actor.clock.wall() + Duration::from_secs(30))),
            role_only_expires: (!bound).then(|| actor.clock.wall() + Duration::from_secs(30)),
            session_version: Some(RecordVersion::fresh().expect("record version")),
            reply,
        });
        receiver.try_recv().expect("reply").expect("registered")
    }

    fn drain_reply(
        actor: &mut ControllerActor<TestClock>,
        key: WorkerKey,
        draining: bool,
    ) -> Result<(), PortError> {
        let worker = actor.scheduler.workers().get(key).expect("worker");
        let (reply, mut result) = oneshot::channel();
        actor.handle_control_msg(ControlMsg::SetDraining {
            fleet: worker.fleet_name.clone(),
            instance: worker.instance.as_ref().clone(),
            draining,
            reply,
        });
        result.try_recv().expect("reply")
    }

    fn set_draining(actor: &mut ControllerActor<TestClock>, key: WorkerKey, draining: bool) {
        drain_reply(actor, key, draining).expect("set draining");
    }

    #[test]
    fn unbound_draining_session_cannot_approve_retirement() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let worker = register_for_retirement(&mut actor, 1, false, None);
        set_draining(&mut actor, worker.key, true);
        let (reply, mut receiver) = oneshot::channel();
        actor.handle_control_msg(ControlMsg::Snapshot {
            into: SchedulerSnapshot::default(),
            reply,
        });
        let snapshot = receiver.try_recv().expect("snapshot");
        assert!(
            snapshot.workers.iter().any(
                |row| row.id == worker.worker_id && row.placement.instance_bound == Some(false)
            )
        );
        let now = actor.now();
        assert!(
            actor
                .retire_worker(now, &worker.worker_id, now.wall)
                .is_none()
        );
        actor.clock.advance(Duration::from_secs(10));
        let now = actor.now();
        assert!(
            actor
                .retire_worker(now, &worker.worker_id, now.wall)
                .is_none()
        );
    }

    #[test]
    fn worker_session_binding_tracks_reenrollment() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        for (generation, bound) in [(1, false), (2, true)] {
            let worker = register_for_retirement(&mut actor, generation, bound, None);
            let (reply, mut receiver) = oneshot::channel();
            actor.handle_control_msg(ControlMsg::Snapshot {
                into: SchedulerSnapshot::default(),
                reply,
            });
            let snapshot = receiver.try_recv().expect("snapshot");
            let row = snapshot
                .workers
                .iter()
                .find(|row| row.id == worker.worker_id)
                .expect("registered worker");
            assert_eq!(row.placement.instance_bound, Some(bound));
            if bound {
                actor.clock.advance(Duration::from_secs(30));
                let now = actor.now();
                assert_eq!(
                    actor.worker_outbound[&worker.key].instance_bound(now.wall),
                    Some(false)
                );
                assert!(
                    actor
                        .retire_worker(now, &worker.worker_id, now.wall)
                        .is_none()
                );
            }
        }
    }

    fn assert_retiring(result: Result<(), PortError>) {
        let error = result.expect_err("retiring worker cannot cancel drain");
        assert!(
            matches!(
                error,
                PortError::Rejected {
                    reason: Rejection::WorkerRetiring,
                    ..
                }
            ),
            "expected worker retirement refusal, got {error:?}"
        );
    }

    #[test]
    fn retirement_directive_prevents_cancel_drain_and_requires_ack() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let mut worker = register_for_retirement(&mut actor, 1, true, None);
        set_draining(&mut actor, worker.key, true);
        let incarnation = actor.clock.wall();
        assert!(
            actor
                .retire_worker(actor.now(), &worker.worker_id, incarnation)
                .is_none()
        );
        let request = std::iter::from_fn(|| worker.outbound.try_recv().ok())
            .find_map(|message| match message {
                WorkerOutbound::Retire(request) => Some(request),
                _ => None,
            })
            .expect("retirement directive");
        assert!(
            !actor
                .scheduler
                .workers()
                .get(worker.key)
                .expect("worker")
                .drain()
                .is_cordoned()
        );
        assert_retiring(drain_reply(&mut actor, worker.key, false));
        assert!(
            !actor
                .scheduler
                .workers()
                .get(worker.key)
                .expect("worker")
                .drain()
                .is_cordoned()
        );
        assert!(
            actor
                .scheduler
                .workers()
                .get(worker.key)
                .expect("worker")
                .drain()
                .is_draining()
        );
        assert!(
            !std::iter::from_fn(|| worker.outbound.try_recv().ok())
                .any(|message| matches!(message, WorkerOutbound::SetDraining(false)))
        );
        actor.handle_worker_msg(WorkerMsg::Retired {
            worker: worker.key,
            acknowledgment: request,
        });
        assert!(
            actor
                .retire_worker(actor.now(), &worker.worker_id, incarnation)
                .is_some(),
            "approval after ack"
        );
    }

    #[test]
    fn reconnecting_retired_worker_is_cordoned_before_dispatch() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let watch = execute(&mut actor, "operations/waiting");
        let mut worker = register_for_retirement(
            &mut actor,
            1,
            true,
            Some(proto::AdmissionState {
                retiring: true,
                evacuating: proto::EvacuationReason::Unspecified as i32,
            }),
        );
        let member = actor.scheduler.workers().get(worker.key).expect("worker");
        assert!(!actor.can_cancel_drain(&member.fleet_name, &member.instance));
        assert_retiring(drain_reply(&mut actor, worker.key, false));
        assert!(
            actor
                .scheduler
                .workers()
                .get(worker.key)
                .expect("worker")
                .drain()
                .is_draining()
        );
        assert_eq!(watch.current().update, OperationUpdate::Queued);
        assert!(
            !std::iter::from_fn(|| worker.outbound.try_recv().ok())
                .any(|message| matches!(message, WorkerOutbound::Assign(_)))
        );
    }

    fn retirement_directive(worker: &mut RegisteredWorker) -> Option<proto::Retirement> {
        std::iter::from_fn(|| worker.outbound.try_recv().ok()).find_map(|message| match message {
            WorkerOutbound::Retire(request) => Some(request),
            _ => None,
        })
    }

    /// Drains `worker`, requests its retirement, and acknowledges the directive.
    fn acknowledge_retirement(
        actor: &mut ControllerActor<TestClock>,
        worker: &mut RegisteredWorker,
        incarnation: Timestamp,
    ) {
        set_draining(actor, worker.key, true);
        assert!(
            actor
                .retire_worker(actor.now(), &worker.worker_id, incarnation)
                .is_none()
        );
        let request = retirement_directive(worker).expect("retirement directive");
        actor.handle_worker_msg(WorkerMsg::Retired {
            worker: worker.key,
            acknowledgment: request,
        });
    }

    #[test]
    fn second_connection_of_an_instance_blocks_an_acknowledged_approval() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let mut first = register_for_retirement(&mut actor, 1, true, None);
        let incarnation = actor.clock.wall();
        acknowledge_retirement(&mut actor, &mut first, incarnation);
        assert!(
            actor
                .retire_worker(actor.now(), &first.worker_id, incarnation)
                .is_some(),
            "the acknowledged session is approved while it is the instance's only connection"
        );
        let _second = register_for_retirement(&mut actor, 2, true, None);
        assert!(
            actor
                .retire_worker(actor.now(), &first.worker_id, incarnation)
                .is_none(),
            "a second connection of the same instance blocks the approval"
        );
    }

    #[test]
    fn revoked_lease_blocks_an_acknowledged_approval() {
        let (mut actor, _, _) = actor();
        let keeper = active_retirement_epoch(&mut actor);
        let mut worker = register_for_retirement(&mut actor, 1, true, None);
        let incarnation = actor.clock.wall();
        acknowledge_retirement(&mut actor, &mut worker, incarnation);
        assert!(
            actor
                .retire_worker(actor.now(), &worker.worker_id, incarnation)
                .is_some()
        );
        keeper.revoke();
        assert!(
            actor
                .retire_worker(actor.now(), &worker.worker_id, incarnation)
                .is_none(),
            "a revoked lease cannot approve retirement"
        );
    }

    #[test]
    fn expired_instance_proof_blocks_an_acknowledged_approval() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let mut worker = register_for_retirement(&mut actor, 1, true, None);
        let incarnation = actor.clock.wall();
        acknowledge_retirement(&mut actor, &mut worker, incarnation);
        assert!(
            actor
                .retire_worker(actor.now(), &worker.worker_id, incarnation)
                .is_some()
        );
        actor.clock.advance(Duration::from_secs(31));
        assert!(
            actor
                .retire_worker(actor.now(), &worker.worker_id, incarnation)
                .is_none(),
            "an expired instance proof cannot approve retirement"
        );
    }

    #[test]
    fn approval_carries_the_acknowledging_session_version_across_reconnect() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let version_of = |actor: &ControllerActor<TestClock>, key: WorkerKey| {
            actor.worker_outbound[&key]
                .session_version
                .expect("admitted session version")
        };
        let mut first = register_for_retirement(&mut actor, 1, true, None);
        let incarnation = actor.clock.wall();
        acknowledge_retirement(&mut actor, &mut first, incarnation);
        let first_approval = actor
            .retire_worker(actor.now(), &first.worker_id, incarnation)
            .expect("first approval");
        assert_eq!(
            first_approval.session_version,
            version_of(&actor, first.key)
        );

        actor.handle_worker_msg(WorkerMsg::Lost { worker: first.key });
        let mut second = register_for_retirement(&mut actor, 2, true, None);
        acknowledge_retirement(&mut actor, &mut second, incarnation);
        let second_approval = actor
            .retire_worker(actor.now(), &second.worker_id, incarnation)
            .expect("second approval");
        assert_eq!(
            second_approval.session_version,
            version_of(&actor, second.key)
        );
        assert_ne!(
            first_approval.session_version,
            second_approval.session_version
        );
    }

    #[test]
    fn role_only_negotiated_session_is_never_directed_or_approved() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let mut worker = register_for_retirement(&mut actor, 1, false, None);
        set_draining(&mut actor, worker.key, true);
        let incarnation = actor.clock.wall();
        for _ in 0..3 {
            actor.clock.advance(Duration::from_secs(10));
            assert!(
                actor
                    .retire_worker(actor.now(), &worker.worker_id, incarnation)
                    .is_none()
            );
        }
        assert!(
            retirement_directive(&mut worker).is_none(),
            "a role-only certificate is never sent a retirement directive"
        );
    }

    #[test]
    fn evacuation_is_confirmed_only_when_the_actor_can_cordon() {
        for bound in [false, true] {
            let (mut actor, _, _) = actor();
            let _keeper = active_retirement_epoch(&mut actor);
            let mut worker = register_for_retirement(&mut actor, 1, bound, None);
            actor.handle_worker_msg(WorkerMsg::Admission {
                worker: worker.key,
                evacuation: Some(WorkerEvacuation::SpotInterruption),
                admission: None,
            });
            let confirmed =
                std::iter::from_fn(|| worker.outbound.try_recv().ok()).find_map(|message| {
                    match message {
                        WorkerOutbound::EvacuationConfirmed(confirmation) => Some(confirmation),
                        _ => None,
                    }
                });
            assert_eq!(
                confirmed,
                bound.then_some(proto::EvacuationConfirmed {
                    reason: proto::EvacuationReason::SpotInterruption as i32,
                    epoch: 7,
                })
            );
            let member = actor.scheduler.workers().get(worker.key).expect("worker");
            assert_eq!(
                actor.can_cancel_drain(&member.fleet_name, &member.instance),
                !bound
            );
            let result = drain_reply(&mut actor, worker.key, false);
            if bound {
                assert_retiring(result);
            } else {
                result.expect("unconfirmed evacuation does not own drain intent");
            }
            assert_eq!(
                actor
                    .scheduler
                    .workers()
                    .get(worker.key)
                    .expect("worker")
                    .drain()
                    .is_draining(),
                bound
            );
        }
    }

    /// The reasons of the replacement cordons the controller would publish.
    fn replacement_reasons(
        actor: &mut ControllerActor<TestClock>,
    ) -> Vec<Option<ReplacementReason>> {
        let mut into = SchedulerSnapshot::default();
        actor.scheduler.snapshot(actor.now(), &mut into);
        into.cordons.iter().map(|cordon| cordon.replacing).collect()
    }

    fn replace_for_rollout(actor: &mut ControllerActor<TestClock>, key: WorkerKey) {
        let worker = actor.scheduler.workers().get(key).expect("worker");
        let (reply, mut result) = oneshot::channel();
        actor.handle_control_msg(ControlMsg::ReplaceInstance {
            fleet: worker.fleet_name.clone(),
            instance: worker.instance.as_ref().clone(),
            standby: None,
            reason: ReplacementReason::Rollout,
            reply,
        });
        result.try_recv().expect("reply").expect("replaced");
    }

    #[test]
    fn an_interruption_notice_cordons_and_is_confirmed() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let mut worker = register_for_retirement(&mut actor, 1, true, None);
        assert_eq!(replacement_reasons(&mut actor), []);
        actor.handle_worker_msg(WorkerMsg::Admission {
            worker: worker.key,
            evacuation: reported_evacuation(proto::EvacuationReason::SpotInterruption),
            admission: None,
        });
        assert_eq!(
            replacement_reasons(&mut actor),
            [Some(ReplacementReason::SpotInterruption)]
        );
        assert!(
            std::iter::from_fn(|| worker.outbound.try_recv().ok())
                .any(|message| matches!(message, WorkerOutbound::EvacuationConfirmed(_)))
        );
    }

    #[test]
    fn a_rebalance_recommendation_in_a_keep_alive_installs_no_cordon() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let mut worker = register_for_retirement(&mut actor, 1, true, None);
        actor.handle_worker_msg(WorkerMsg::Admission {
            worker: worker.key,
            evacuation: reported_evacuation(proto::EvacuationReason::RebalanceRecommendation),
            admission: None,
        });
        assert_eq!(replacement_reasons(&mut actor), []);
        assert!(
            !std::iter::from_fn(|| worker.outbound.try_recv().ok())
                .any(|message| matches!(message, WorkerOutbound::EvacuationConfirmed(_))),
            "a recommendation is not confirmed to the worker"
        );
        let member = actor.scheduler.workers().get(worker.key).expect("worker");
        assert!(actor.can_cancel_drain(&member.fleet_name, &member.instance));
    }

    #[test]
    fn a_worker_registering_with_a_latched_recommendation_is_cordoned_as_retiring() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let _worker = register_for_retirement(
            &mut actor,
            1,
            true,
            Some(proto::AdmissionState {
                retiring: false,
                evacuating: proto::EvacuationReason::RebalanceRecommendation as i32,
            }),
        );
        assert_eq!(
            replacement_reasons(&mut actor),
            [Some(ReplacementReason::Retirement)],
            "the worker already refuses work: an earlier release confirmed the recommendation"
        );
    }

    #[test]
    fn a_keep_alive_reporting_a_latched_recommendation_cordons_as_retiring() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let worker = register_for_retirement(&mut actor, 1, true, None);
        assert_eq!(replacement_reasons(&mut actor), []);
        actor.handle_worker_msg(WorkerMsg::Admission {
            worker: worker.key,
            evacuation: None,
            admission: Some(proto::AdmissionState {
                retiring: false,
                evacuating: proto::EvacuationReason::RebalanceRecommendation as i32,
            }),
        });
        assert_eq!(
            replacement_reasons(&mut actor),
            [Some(ReplacementReason::Retirement)]
        );
        let member = actor.scheduler.workers().get(worker.key).expect("worker");
        assert!(!actor.can_cancel_drain(&member.fleet_name, &member.instance));
    }

    #[test]
    fn a_worker_that_registers_retiring_cordons_for_retirement() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let _worker = register_for_retirement(
            &mut actor,
            1,
            true,
            Some(proto::AdmissionState {
                retiring: true,
                evacuating: proto::EvacuationReason::Unspecified as i32,
            }),
        );
        assert_eq!(
            replacement_reasons(&mut actor),
            [Some(ReplacementReason::Retirement)]
        );
    }

    #[test]
    fn a_registration_carrying_an_evacuation_cordons_for_that_signal() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let _worker = register_for_retirement(
            &mut actor,
            1,
            true,
            Some(proto::AdmissionState {
                retiring: false,
                evacuating: proto::EvacuationReason::SpotInterruption as i32,
            }),
        );
        assert_eq!(
            replacement_reasons(&mut actor),
            [Some(ReplacementReason::SpotInterruption)]
        );
    }

    #[test]
    fn a_controller_replacement_is_a_rollout_and_never_replaces_an_earlier_reason() {
        let (mut actor, _, _) = actor();
        let _keeper = active_retirement_epoch(&mut actor);
        let worker = register_for_retirement(&mut actor, 1, true, None);
        replace_for_rollout(&mut actor, worker.key);
        assert_eq!(
            replacement_reasons(&mut actor),
            [Some(ReplacementReason::Rollout)]
        );
        actor.handle_worker_msg(WorkerMsg::Admission {
            worker: worker.key,
            evacuation: Some(WorkerEvacuation::SpotInterruption),
            admission: None,
        });
        assert_eq!(
            replacement_reasons(&mut actor),
            [Some(ReplacementReason::Rollout)],
            "the cordon keeps the reason it began with"
        );
    }

    fn register_candidate(
        actor: &mut ControllerActor<TestClock>,
        generation: u8,
        single_use: bool,
        max_inflight: Option<std::num::NonZeroU32>,
    ) -> RegisteredWorker {
        register_instance(actor, "i-fair", generation, single_use, max_inflight)
    }

    fn register_instance(
        actor: &mut ControllerActor<TestClock>,
        instance: &str,
        generation: u8,
        single_use: bool,
        max_inflight: Option<std::num::NonZeroU32>,
    ) -> RegisteredWorker {
        let mut registration = registration(
            actor,
            InstanceId::try_new(instance).expect("instance"),
            generation,
        );
        registration.max_inflight = max_inflight;
        registration.single_use = single_use;
        let (reply, mut receiver) = oneshot::channel();
        actor.handle_worker_msg(WorkerMsg::Register {
            registration: Box::new(registration),
            admission: None,
            instance_proof: None,
            role_only_expires: None,
            session_version: None,
            reply,
        });
        receiver.try_recv().expect("reply").expect("registered")
    }

    #[derive(Default)]
    struct GateAge(parking_lot::Mutex<Option<Duration>>);

    impl SyncInstrument<f64> for GateAge {
        fn measure(&self, measurement: f64, attributes: &[KeyValue]) {
            if attributes.contains(&KeyValue::new("fleet", "small"))
                && attributes.contains(&KeyValue::new("tier", "gate"))
            {
                *self.0.lock() = Some(Duration::from_secs_f64(measurement));
            }
        }
    }

    #[test]
    fn headroom_age_advances_without_state_polling() {
        let (mut actor, _control_tx, _worker_tx) = actor();
        let age = Arc::new(GateAge::default());
        actor.headroom_age = Gauge::new(Arc::clone(&age) as Arc<dyn SyncInstrument<f64>>);
        let _worker = register_candidate(&mut actor, 1, false, std::num::NonZeroU32::new(1));
        let _occupant = execute(&mut actor, "operations/occupant");
        let held = try_execute(&mut actor, "operations/held", 200).expect("admitted");
        assert_eq!(
            actor
                .scheduler
                .queue()
                .headroom(0)
                .expect("gate hold")
                .0
                .key,
            held.key()
        );
        assert_eq!(*age.0.lock(), Some(Duration::ZERO));

        let clock = Arc::clone(&actor.clock);
        let mut context = Context::from_waker(Waker::noop());
        for expected in [3, 6] {
            let mut iteration = std::pin::pin!(actor.run_iteration());
            assert!(iteration.as_mut().poll(&mut context).is_pending());
            clock.advance(Duration::from_secs(3));
            assert_eq!(
                iteration.as_mut().poll(&mut context),
                Poll::Ready(false),
                "the metric deadline must wake the actor without state requests or worker events"
            );
            assert_eq!(*age.0.lock(), Some(Duration::from_secs(expected)));
        }
        let (reply, mut cancelled) = oneshot::channel();
        actor.handle_client_msg(ClientMsg::Cancel {
            operation: held.key(),
            reply,
        });
        cancelled.try_recv().expect("cancellation reply");
        assert_eq!(*age.0.lock(), Some(Duration::ZERO));

        let mut idle = std::pin::pin!(actor.run_iteration());
        assert!(idle.as_mut().poll(&mut context).is_pending());
        clock.advance(Duration::from_secs(2));
        assert!(
            idle.as_mut().poll(&mut context).is_pending(),
            "no metric wake after the fleet loses its last hold"
        );
    }

    fn probed(actor: &mut ControllerActor<TestClock>) -> Probe {
        let (probe, metrics) = Probe::new(
            actor
                .scheduler
                .capacity()
                .current()
                .fleets()
                .iter()
                .map(FleetProperties::name),
        );
        actor.queue_metrics = metrics;
        probe
    }

    fn depth(probe: &Probe, fleet: &str, tier: &str) -> Option<u64> {
        probe.gauge(
            "gang.scheduler.queue.depth",
            &[("fleet", fleet), ("tier", tier)],
        )
    }

    fn cpu(probe: &Probe, metric: &str) -> Option<u64> {
        probe.gauge(
            &format!("gang.scheduler.cpu.{metric}"),
            &[("fleet", "small")],
        )
    }

    fn queue_waits(probe: &Probe, fleet: &str, tier: &str) -> Option<Waits> {
        probe.waits(
            "gang.scheduler.queue.wait",
            &[("fleet", fleet), ("tier", tier)],
        )
    }

    fn execute_on(
        actor: &mut ControllerActor<TestClock>,
        name: &str,
        priority: i32,
        isa: Isa,
    ) -> OperationWatch {
        let mut spec = execute_spec(name, priority);
        spec.request
            .platform_properties
            .insert(property::ISA.to_owned(), isa.to_string());
        submit(actor, spec).expect("admitted")
    }

    fn keep_alive(
        actor: &mut ControllerActor<TestClock>,
        worker: &RegisteredWorker,
        load: Option<WorkerLoadSnapshot>,
    ) {
        actor.handle_worker_msg(WorkerMsg::Event {
            worker: worker.key,
            event: WorkerEvent::KeepAlive {
                cache: None,
                memory_capacity: None,
                load,
                inflight: Vec::new(),
            },
            completion: None,
        });
    }

    fn load(pool: u64, higher_tiers: Option<[u64; 2]>) -> WorkerLoadSnapshot {
        let tier = |observed_millicores| TierCpuLoad {
            observed_millicores,
            saturated: false,
            elastic_millicores: 0,
            cpu_psi_percent: None,
        };
        WorkerLoadSnapshot {
            observed_cpu_millicores: pool,
            non_guaranteed_observed_cpu_millicores: pool,
            cpu_psi_percent: 0,
            cpu_saturated: false,
            reclaimable_cpu_millicores: 0,
            sample_seq: 1,
            observed_assign_seq: 0,
            higher_tier_cpu: higher_tiers
                .map(|[gate, interactive]| HigherTierCpuLoad::new(tier(gate), tier(interactive))),
        }
    }

    #[test]
    fn queue_depth_reports_every_fleet_and_tier_and_drops_on_assignment() {
        let (mut actor, _control_tx, _worker_tx) = actor_with_fleets(
            SchedulerPolicy::default(),
            &[("small", Isa::X86_64), ("arm", Isa::Aarch64)],
        );
        let probe = probed(&mut actor);
        let _queued = [
            execute_on(&mut actor, "operations/gate", 200, Isa::X86_64),
            execute_on(&mut actor, "operations/background-1", 0, Isa::X86_64),
            execute_on(&mut actor, "operations/background-2", 0, Isa::X86_64),
            execute_on(&mut actor, "operations/interactive", 100, Isa::Aarch64),
        ];
        actor.sample_queue_metrics(actor.clock.monotonic());
        for (fleet, tier, expected) in [
            ("small", "gate", 1),
            ("small", "interactive", 0),
            ("small", "background", 2),
            ("arm", "gate", 0),
            ("arm", "interactive", 1),
            ("arm", "background", 0),
        ] {
            assert_eq!(depth(&probe, fleet, tier), Some(expected), "{fleet}/{tier}");
        }

        // The harness dispatches two actions per pass, highest priority first.
        let _worker = register_worker(&mut actor, 1);
        actor.sample_queue_metrics(actor.clock.monotonic());
        for (tier, expected) in [("gate", 0), ("interactive", 0), ("background", 1)] {
            assert_eq!(depth(&probe, "small", tier), Some(expected), "small/{tier}");
        }
        assert_eq!(depth(&probe, "arm", "interactive"), Some(1));
    }

    #[test]
    fn queue_gauges_are_sampled_on_the_metrics_interval() {
        let (mut actor, _control_tx, _worker_tx) = actor_with_policy(SchedulerPolicy::default());
        let probe = probed(&mut actor);
        actor.sample_queue_metrics(actor.clock.monotonic());
        assert_eq!(depth(&probe, "small", "gate"), Some(0));

        let _queued = try_execute(&mut actor, "operations/gate", 200).expect("admitted");
        assert_eq!(
            depth(&probe, "small", "gate"),
            Some(0),
            "gauges change only at samples"
        );
        let clock = Arc::clone(&actor.clock);
        let mut context = Context::from_waker(Waker::noop());
        let mut iteration = std::pin::pin!(actor.run_iteration());
        assert!(iteration.as_mut().poll(&mut context).is_pending());
        clock.advance(crate::queue_metrics::SAMPLE_INTERVAL);
        assert_eq!(iteration.as_mut().poll(&mut context), Poll::Ready(false));
        assert_eq!(depth(&probe, "small", "gate"), Some(1));
    }

    #[test]
    fn queue_wait_is_measured_from_the_latest_queue_entry() {
        let (mut actor, _control_tx, _worker_tx) = actor_with_policy(SchedulerPolicy {
            worker_timeout: Duration::from_mins(1),
            ..SchedulerPolicy::default()
        });
        let probe = probed(&mut actor);
        let _queued = try_execute(&mut actor, "operations/gate", 200).expect("admitted");
        actor.clock.advance(Duration::from_secs(15));
        let lost = register_instance(&mut actor, "i-first", 1, false, None);
        assert_eq!(
            queue_waits(&probe, "small", "gate"),
            Some(Waits {
                count: 1,
                sum: 15.0
            })
        );

        actor.handle_worker_msg(WorkerMsg::Lost { worker: lost.key });
        actor.clock.advance(Duration::from_secs(7));
        let _replacement = register_instance(&mut actor, "i-second", 2, false, None);
        assert_eq!(
            queue_waits(&probe, "small", "gate"),
            Some(Waits { count: 1, sum: 7.0 }),
            "the retry waited from its requeue, not from first submission"
        );
        assert_eq!(queue_waits(&probe, "small", "background"), None);
    }

    #[test]
    fn fleet_cpu_gauges_sum_reservations_samples_and_live_capacity() {
        let (mut actor, _control_tx, _worker_tx) = actor_with_policy(SchedulerPolicy {
            worker_timeout: Duration::from_mins(1),
            ..SchedulerPolicy::default()
        });
        let probe = probed(&mut actor);
        let _queued = ["2000", "1000"].map(|millicores| {
            let mut spec = execute_spec(&format!("operations/cpu-{millicores}"), 0);
            spec.request
                .platform_properties
                .insert(property::CPU_MILLICORES.to_owned(), millicores.to_owned());
            submit(&mut actor, spec).expect("admitted")
        });
        let first = register_instance(&mut actor, "i-first", 1, false, None);
        let second = register_instance(&mut actor, "i-second", 2, false, None);
        keep_alive(&mut actor, &first, Some(load(2_000, Some([700, 800]))));
        keep_alive(&mut actor, &second, Some(load(500, None)));
        actor.sample_queue_metrics(actor.clock.monotonic());
        assert_eq!(cpu(&probe, "reserved"), Some(3_000));
        assert_eq!(
            cpu(&probe, "observed"),
            Some(2_500),
            "pool readings, not a sum over tiers"
        );
        assert_eq!(cpu(&probe, "capacity"), Some(16_000));

        actor.clock.advance(Duration::from_secs(40));
        keep_alive(&mut actor, &first, None);
        actor.clock.advance(Duration::from_secs(40));
        actor.advance_due_timers(actor.now());
        actor.sample_queue_metrics(actor.clock.monotonic());
        assert_eq!(
            cpu(&probe, "capacity"),
            Some(8_000),
            "the silent worker timed out"
        );
        assert_eq!(cpu(&probe, "observed"), Some(0), "no load sample remains");
        assert_eq!(cpu(&probe, "reserved"), Some(3_000));
    }

    fn idle_gauge(probe: &Probe, metric: &str, kind: &str) -> Option<u64> {
        probe.gauge(
            &format!("gang.scheduler.{metric}.idle"),
            &[("fleet", "small"), ("kind", kind)],
        )
    }

    #[test]
    fn fleet_idle_gauges_separate_held_capacity_from_genuinely_free_capacity() {
        let (mut actor, _control_tx, _worker_tx) = actor_with_policy(SchedulerPolicy::default());
        let probe = probed(&mut actor);
        let w1 = register_instance(&mut actor, "i-idle-1", 1, false, None);
        let _w2 = register_instance(&mut actor, "i-idle-2", 2, false, None);
        let worker_mem = actor
            .scheduler
            .workers()
            .get(w1.key)
            .expect("w1")
            .ledger
            .capacity()
            .memory
            .get();

        // Both workers start idle and unheld: 16,000 mc and 2 * worker_mem genuinely free.
        actor.sample_queue_metrics(actor.clock.monotonic());
        assert_eq!(idle_gauge(&probe, "cpu", "free"), Some(16_000));
        assert_eq!(idle_gauge(&probe, "memory", "free"), Some(worker_mem * 2));
        assert_eq!(idle_gauge(&probe, "workers", "free"), Some(2));
        assert_eq!(idle_gauge(&probe, "cpu", "held"), Some(0));

        // Place one 6-core action on each worker (leaving 2 cores free on each), then queue an
        // 8-core Gate action which holds one worker to drain while leaving the other unheld.
        for name in ["operations/run-1", "operations/run-2"] {
            let mut spec = execute_spec(name, 100);
            spec.request
                .platform_properties
                .insert(property::CPU_MILLICORES.to_owned(), "6000".to_owned());
            let _ = submit(&mut actor, spec).expect("running admitted");
        }
        let running_mem = actor
            .scheduler
            .workers()
            .get(w1.key)
            .expect("w1")
            .ledger
            .reserved()
            .memory
            .get();
        let mut gate = execute_spec("operations/gate-holder", 250);
        gate.request
            .platform_properties
            .insert(property::CPU_MILLICORES.to_owned(), "8000".to_owned());
        let _gate = submit(&mut actor, gate).expect("gate admitted");

        actor.sample_queue_metrics(actor.clock.monotonic());
        let expected_free_mem = worker_mem - running_mem;
        assert_eq!(
            idle_gauge(&probe, "cpu", "held"),
            Some(2_000),
            "held worker's unreserved CPU is reported under kind=held, not kind=free"
        );
        assert_eq!(
            idle_gauge(&probe, "cpu", "free"),
            Some(2_000),
            "unheld worker's unreserved CPU stays genuinely free"
        );
        assert_eq!(
            idle_gauge(&probe, "memory", "held"),
            Some(expected_free_mem)
        );
        assert_eq!(
            idle_gauge(&probe, "memory", "free"),
            Some(expected_free_mem)
        );
        assert_eq!(idle_gauge(&probe, "workers", "free"), Some(0));
    }

    #[test]
    fn attribution_starts_the_next_queue_phase_at_preemption_requeue() {
        let (mut actor, _control_tx, _worker_tx) = actor_with_policy(SchedulerPolicy {
            worker_timeout: Duration::from_mins(1),
            ..SchedulerPolicy::default()
        });
        let probe = probed(&mut actor);
        let mut worker = register_worker(&mut actor, 1);
        seed_backfill_durations(&mut actor);

        let mut blocker = execute_spec("operations/blocker", 10);
        blocker.request.mnemonic = Some(gang_types::Mnemonic::try_new("Blocker").unwrap());
        let blocker = submit(&mut actor, blocker).expect("blocker admitted");
        let blocker_id = accept_assignment(&mut actor, &mut worker);
        let mut head = execute_spec("operations/head", 200);
        head.request.platform_properties.insert(
            property::MEMORY_KB.to_owned(),
            (8 * 1024 * 1024).to_string(),
        );
        let head = submit(&mut actor, head).expect("head admitted");
        assert_eq!(head.current().update, OperationUpdate::Queued);
        let mut fill = execute_spec("operations/fill", 100);
        fill.request.target = Some(gang_types::TargetLabel::try_new("//test:fill").unwrap());
        fill.request.mnemonic = Some(gang_types::Mnemonic::try_new("Fill").unwrap());
        let fill = submit(&mut actor, fill).expect("fill admitted");
        let first_id = accept_assignment(&mut actor, &mut worker);

        actor.clock.advance(Duration::from_secs(12));
        actor.advance_due_timers(actor.now());
        let WorkerOutbound::Kill(kill) = worker.outbound.try_recv().expect("lease revocation")
        else {
            panic!("expected lease revocation");
        };
        assert_eq!(kill.attempt, first_id.as_str());
        actor.clock.advance(Duration::from_secs(2));
        let requeued_at = actor.now().wall;
        complete_attempt(
            &mut actor,
            worker.key,
            first_id.clone(),
            CompletionStatus::Failed(gang_scheduler::WorkerFailure {
                code: WorkerFailureCode::Permanent(RpcCode::Cancelled as i32),
                message: String::new(),
                details: Vec::new(),
            }),
        );
        assert_eq!(fill.current().update, OperationUpdate::Preempted);

        complete_attempt(&mut actor, worker.key, blocker_id, CompletionStatus::Ok);
        assert_eq!(blocker.current().update, OperationUpdate::Completed);
        let head_id = accept_assignment(&mut actor, &mut worker);
        actor.clock.advance(Duration::from_secs(3));
        let dispatched_at = actor.now().wall;
        complete_attempt(&mut actor, worker.key, head_id, CompletionStatus::Ok);
        let retry_id = accept_assignment(&mut actor, &mut worker);
        assert_ne!(retry_id, first_id);
        actor.clock.advance(Duration::from_secs(1));
        let finished_at = actor.now().wall;
        complete_attempt(
            &mut actor,
            worker.key,
            retry_id.clone(),
            CompletionStatus::Ok,
        );

        assert_eq!(
            queue_waits(&probe, "small", "interactive"),
            Some(Waits { count: 2, sum: 3.0 }),
            "the first assignment waited nothing and the retry waited from the preemption requeue"
        );
        let attempts = &attribution(&actor, fill.name())
            .expect("attribution")
            .attempts;
        assert_eq!(attempts.len(), 2);
        let retry = &attempts[1];
        assert_eq!(retry.id, retry_id);
        assert_eq!(
            retry.times.queued,
            Phase::reported(requeued_at, dispatched_at),
            "retry queue phase starts at preemption requeue"
        );
        assert_eq!(retry.times.whole, Phase::reported(requeued_at, finished_at));
    }

    fn seed_backfill_durations(actor: &mut ControllerActor<TestClock>) {
        let now = actor.now().wall;
        let policy = actor.scheduler.policy();
        let mut learned = Learned::new(&policy.actions, &policy.scaling, 1).expect("learned");
        let durations = learned.histories_mut().durations_mut();
        durations.record("", "Blocker", 12_000, now);
        for _ in 0..policy.actions.headroom.min_backfill_samples.get() {
            durations.record("//test:fill", "Fill", 2_000, now);
        }
        let mut history = Vec::new();
        learned.snapshot(now, &mut history);
        actor
            .scheduler
            .restore_learned_history(now, &history)
            .expect("history");
    }

    fn accept_assignment(
        actor: &mut ControllerActor<TestClock>,
        worker: &mut RegisteredWorker,
    ) -> AttemptId {
        let WorkerOutbound::Assign(assign) = worker.outbound.try_recv().expect("assignment") else {
            panic!("expected assignment");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt id");
        actor.handle_worker_msg(WorkerMsg::Event {
            worker: worker.key,
            event: WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            completion: None,
        });
        attempt_id
    }

    fn complete_attempt(
        actor: &mut ControllerActor<TestClock>,
        worker: WorkerKey,
        attempt_id: AttemptId,
        status: CompletionStatus,
    ) {
        actor.handle_worker_msg(WorkerMsg::Event {
            worker,
            event: WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status,
                execution_timestamps: None,
            }),
            completion: None,
        });
    }

    #[test]
    fn attribution_bounds_attempt_history_across_worker_losses() {
        let (mut actor, _control_tx, _worker_tx) = actor();
        let watch = execute(&mut actor, "operations/losses");
        let mut attempts = VecDeque::new();
        for generation in 1..=6 {
            let mut worker = register_worker(&mut actor, generation);
            let WorkerOutbound::Assign(assign) = worker.outbound.try_recv().expect("assignment")
            else {
                panic!("expected assignment");
            };
            attempts.push_back(assign.attempt.parse::<AttemptId>().expect("attempt id"));
            actor.handle_worker_msg(WorkerMsg::Lost { worker: worker.key });
        }
        let attribution = attribution(&actor, watch.name()).expect("live operation");
        assert_eq!(attribution.discarded_attempts, 2);
        let retained_ids: Vec<_> = attribution
            .attempts
            .iter()
            .map(|attempt| &attempt.id)
            .collect();
        assert_eq!(retained_ids, attempts.iter().skip(2).collect::<Vec<_>>());
        assert!(
            attribution
                .attempts
                .iter()
                .all(|attempt| attempt.outcome == AttemptOutcome::WorkerLost)
        );
    }

    #[test]
    fn detached_upload_deadline_cannot_restore_discarded_finished_attempt() {
        let completion_timeout = Duration::from_secs(2);
        let (mut actor, _control_tx, _worker_tx) = actor_with_policy(SchedulerPolicy {
            completion_timeout,
            ..SchedulerPolicy::default()
        });
        let watch = execute(&mut actor, "operations/detached-upload");
        let mut uploader = register_candidate(&mut actor, 1, true, None);
        let WorkerOutbound::Assign(first) =
            uploader.outbound.try_recv().expect("initial assignment")
        else {
            panic!("expected initial assignment");
        };
        let first_id: AttemptId = first.attempt.parse().expect("attempt id");
        actor.handle_worker_msg(WorkerMsg::Event {
            worker: uploader.key,
            event: WorkerEvent::Accept {
                attempt_id: first_id.clone(),
            },
            completion: None,
        });
        actor.handle_worker_msg(WorkerMsg::Event {
            worker: uploader.key,
            event: WorkerEvent::Executed(gang_scheduler::WorkerExecuted {
                attempt_id: first_id.clone(),
                usage: gang_scheduler::AttemptUsage::default(),
                termination: gang_scheduler::Termination::Killed(
                    gang_scheduler::KillCause::DiskPressure,
                ),
                side_channel_memory_failure: false,
            }),
            completion: None,
        });
        let initial = attribution(&actor, watch.name()).expect("live operation");
        assert_eq!(initial.attempts[0].id, first_id);
        assert_eq!(initial.attempts[0].outcome, AttemptOutcome::ResourceLimit);

        for generation in 2..=5 {
            let mut worker = register_worker(&mut actor, generation);
            let assignment = worker.outbound.try_recv();
            assert!(
                matches!(assignment, Ok(WorkerOutbound::Assign(_))),
                "retry {generation}: {assignment:?}, operation: {:?}",
                watch.current().update
            );
            actor.handle_worker_msg(WorkerMsg::Lost { worker: worker.key });
        }
        let before = attribution(&actor, watch.name())
            .expect("live operation")
            .clone();
        assert_eq!(before.attempts.len(), 4);
        assert_eq!(before.discarded_attempts, 1);
        assert!(before.attempts.iter().all(|attempt| attempt.id != first_id));

        actor.clock.advance(completion_timeout);
        actor.advance_due_timers(actor.now());
        let WorkerOutbound::Kill(kill) =
            uploader.outbound.try_recv().expect("upload deadline kill")
        else {
            panic!("expected upload deadline kill");
        };
        assert_eq!(kill.attempt, first_id.as_str());
        assert_eq!(kill.reason(), proto::KillReason::DeadlineExceeded);
        assert_eq!(attribution(&actor, watch.name()), Some(&before));
    }

    #[test]
    fn capacity_failures_keep_their_wire_code_in_attribution() {
        let exhausted = RpcCode::ResourceExhausted as i32;
        for code in [
            WorkerFailureCode::DiskShortage,
            WorkerFailureCode::Retryable(exhausted),
        ] {
            let status = CompletionStatus::Failed(WorkerFailure {
                code,
                message: String::new(),
                details: Vec::new(),
            });
            assert_eq!(
                completion_outcome(&status, None),
                AttemptOutcome::Infrastructure(exhausted)
            );
        }
    }

    #[test]
    fn attribution_redacts_worker_failure_payload_preserved_in_reapi_replay() {
        let (mut actor, _control_tx, _worker_tx) = actor();
        let watch = execute(&mut actor, "operations/failure");
        let mut worker = register_worker(&mut actor, 1);
        let WorkerOutbound::Assign(assign) = worker.outbound.try_recv().expect("assignment") else {
            panic!("expected assignment");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt id");
        actor.handle_worker_msg(WorkerMsg::Event {
            worker: worker.key,
            event: WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            completion: None,
        });
        let failure = gang_scheduler::WorkerFailure {
            code: WorkerFailureCode::Permanent(15),
            message: "redaction-probe-private-input".to_owned(),
            details: vec![gang_scheduler::WorkerFailureDetail {
                type_url: "type.googleapis.com/redaction.ProbePrivateDetail".to_owned(),
                value: b"private".to_vec(),
            }],
        };
        actor.handle_worker_msg(WorkerMsg::Event {
            worker: worker.key,
            event: WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Failed(failure.clone()),
                execution_timestamps: None,
            }),
            completion: None,
        });
        actor.clock.advance(Duration::from_secs(61));
        actor.advance_due_timers(actor.now());
        let retained = attribution(&actor, watch.name()).expect("retained attribution");
        assert_eq!(retained.attempts.len(), 1);
        assert_eq!(
            retained.attempts[0].outcome,
            AttemptOutcome::Infrastructure(15)
        );
        let attribution = format!("{retained:?}");
        assert!(!attribution.contains(&failure.message));
        assert!(!attribution.contains(&failure.details[0].type_url));
        let replay = actor
            .handle_watch(actor.now(), watch.name(), None)
            .expect("retained replay");
        assert_eq!(
            replay.current().update,
            OperationUpdate::Failed(gang_scheduler::TerminalFailure::Worker(Arc::new(failure)))
        );
    }

    #[test]
    fn late_staging_report_enriches_retained_cancellation_without_changing_outcome() {
        let (mut actor, _control_tx, _worker_tx) = actor();
        let metrics = actor.terminal_operations.metrics_probe();
        let watch = execute(&mut actor, "instance/operations/cancel");
        let mut worker = register_worker(&mut actor, 1);
        let WorkerOutbound::Assign(assign) = worker.outbound.try_recv().expect("assignment") else {
            panic!("expected assignment");
        };
        let attempt_id: AttemptId = assign.attempt.parse().expect("attempt id");
        actor.handle_worker_msg(WorkerMsg::Event {
            worker: worker.key,
            event: WorkerEvent::Accept {
                attempt_id: attempt_id.clone(),
            },
            completion: None,
        });
        actor
            .scheduler
            .cancel(actor.now(), watch.key(), &mut actor.effects);
        actor.drain_effects(actor.now());
        let id = watch.name().id().expect("operation id");
        let before = actor
            .operation_attribution(id)
            .expect("retained cancellation");
        let attempt = &before.attempts[0];
        assert_eq!(attempt.outcome, AttemptOutcome::Cancelled);
        assert!(attempt.input_fetch.is_none());
        let charged = metrics.bytes();
        let input_fetch = InputHydration {
            elapsed_millis: 10,
            local_blobs: 1,
            local_bytes: 42,
            remote_blobs: 0,
            remote_bytes: 0,
            relayed_blobs: 0,
            relayed_bytes: 0,
            source: gang_spi::InputSource::Unknown,
        };
        actor.clock.advance(Duration::from_millis(20));
        actor.handle_worker_msg(WorkerMsg::Event {
            worker: worker.key,
            event: WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps: None,
            }),
            completion: Some(Box::new(CompletionPayload {
                result: None,
                exit_code: 0,
                error: false,
                execution_error_code: None,
                input_fetch: Some(input_fetch),
            })),
        });
        let after = actor
            .operation_attribution(id)
            .expect("retained cancellation");
        assert_eq!(after.attempts.len(), 1);
        assert_eq!(after.attempts[0].outcome, AttemptOutcome::Cancelled);
        assert_eq!(after.attempts[0].input_fetch, Some(input_fetch));
        assert_eq!(metrics.bytes(), charged);
        let replay = actor
            .handle_watch(actor.now(), watch.name(), None)
            .expect("retained replay");
        assert_eq!(
            replay.current().update,
            OperationUpdate::Cancelled(gang_scheduler::CancelCause::Client)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_backlog_services_client_in_same_iteration() {
        let (mut actor, _control_tx, worker_tx) = actor();
        let name: OperationName = "operations/cancel".parse().expect("name");
        let watch = execute(&mut actor, name.as_str());
        let worker = register_worker(&mut actor, 1);
        for _ in 0..8 {
            worker_tx
                .try_send(WorkerMsg::Event {
                    worker: worker.key,
                    event: WorkerEvent::KeepAlive {
                        cache: None,
                        memory_capacity: None,
                        load: None,
                        inflight: Vec::new(),
                    },
                    completion: None,
                })
                .expect("heartbeat");
        }
        let (reply, mut cancelled) = oneshot::channel();
        actor
            .client_tx
            .try_send(ClientMsg::Cancel {
                operation: watch.key(),
                reply,
            })
            .expect("cancel");
        assert!(!actor.run_iteration().await);
        assert_eq!(
            actor.worker_rx.len(),
            6,
            "exactly one worker batch must drain"
        );
        cancelled
            .try_recv()
            .expect("client cancel must finish in the same iteration");
        assert_eq!(
            watch.current().update,
            OperationUpdate::Cancelled(gang_scheduler::CancelCause::Client)
        );
    }

    #[test]
    fn every_terminal_failure_has_a_status_and_a_kind_in_the_log() {
        use gang_scheduler::{
            EscalationFailure, EscalationFailureReason, KillCause, KillResource, TerminalFailure,
            WorkerFailure, WorkerFailureCode,
        };

        let operation = OperationName::try_new("operations/status").expect("operation");
        let worker = |code| {
            TerminalFailure::Worker(Arc::new(WorkerFailure {
                code,
                message: String::new(),
                details: Vec::new(),
            }))
        };
        let cases = [
            (
                TerminalFailure::DeadlineExceeded {
                    operation: operation.clone(),
                },
                "DEADLINE_EXCEEDED",
                "deadline_exceeded",
            ),
            (
                TerminalFailure::WorkerLossExhausted {
                    operation: operation.clone(),
                    losses: 3,
                },
                "UNAVAILABLE",
                "worker_loss_exhausted",
            ),
            (
                TerminalFailure::Escalation(EscalationFailure {
                    action: operation,
                    resource: KillResource::Memory,
                    cause: KillCause::SoftDisk,
                    measured_peak_kb: None,
                    capacity_kb: 1,
                    reason: EscalationFailureReason::StepBudgetExhausted,
                }),
                "FAILED_PRECONDITION",
                "escalation_exhausted",
            ),
            (
                TerminalFailure::RootfsRetired {
                    operation: OperationName::try_new("operations/pinned").expect("operation"),
                    environment: "host:x".parse().expect("environment"),
                    offered: vec!["host:y".to_owned()],
                },
                "FAILED_PRECONDITION",
                "rootfs_retired",
            ),
            (
                TerminalFailure::MissingBlobs {
                    digests: Vec::new(),
                    failure: Arc::new(WorkerFailure {
                        code: WorkerFailureCode::Permanent(RpcCode::FailedPrecondition as i32),
                        message: String::new(),
                        details: Vec::new(),
                    }),
                },
                "FAILED_PRECONDITION",
                "missing_blobs",
            ),
            (
                worker(WorkerFailureCode::Retryable(RpcCode::Unavailable as i32)),
                "UNAVAILABLE",
                "retries_exhausted",
            ),
            (
                worker(WorkerFailureCode::Permanent(
                    RpcCode::InvalidArgument as i32,
                )),
                "INVALID_ARGUMENT",
                "worker_failure",
            ),
        ];
        for (failure, status, kind) in cases {
            assert_eq!(
                terminal_status(&OperationUpdate::Failed(failure)),
                (status, Some(kind))
            );
        }
        assert_eq!(terminal_status(&OperationUpdate::Completed), ("OK", None));
        assert_eq!(
            terminal_status(&OperationUpdate::Cancelled(
                gang_scheduler::CancelCause::Client
            )),
            ("CANCELLED", None)
        );
    }
}
