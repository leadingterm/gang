//! Bidirectional `leadingterm.gang.worker.v1.WorkerService` server session bridge (`§6.1`, `§6.2`,
//! `§8.2`).
//!
//! Bridges each incoming worker gRPC `Connect` stream to the single-owner controller actor via
//! [`ControllerHandle`]:
//! - Enforces a bounded registration handshake expecting `WorkerMessage::Register` as frame 1,
//!   validating all wire fields into [`WorkerRegistration`].
//! - Emits `ControllerMessage::Registered` (with controller-minted [`WorkerId`] and negotiated
//!   `keepalive_interval`) as the first outbound frame, followed in FIFO order by scheduler
//!   directives (`SetDraining`, `Assign`, `Kill`, `Rehome`) from the worker's bounded outbound
//!   channel.
//! - Forwards inbound worker frames (`Accept`, `Decline`, `Executed`, `Completed`, `KeepAlive`,
//!   `GoingAway`) onto the controller's worker lane, carrying `Executed` timestamps and exit code
//!   into the paired `Completed` [`CompletionPayload`].
//! - Guarantees exact-once [`ControllerHandle::worker_lost`] delivery and inbound-task cleanup on
//!   every termination path (client EOF, transport error, stream drop, protocol violation,
//!   `Rehome`, keepalive timeout, or controller shutdown) via an RAII drop guard.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures::stream::{self, BoxStream};
use gang_clock::{Clock, SystemClock, Timestamp};
use gang_reapi::build::bazel::remote::execution::v2::ActionResult;
use gang_reapi::google::rpc::{Code as RpcCode, ErrorInfo, Status as RpcStatus};
use gang_reapi::leadingterm::gang::worker::v1 as proto;
use gang_reapi::leadingterm::gang::worker::v1::completed::Outcome as CompletedOutcome;
use gang_reapi::leadingterm::gang::worker::v1::controller_message::Kind as ControllerKind;
use gang_reapi::leadingterm::gang::worker::v1::worker_message::Kind as WorkerKind;
use gang_reapi::leadingterm::gang::worker::v1::worker_service_server::{
    WorkerService, WorkerServiceServer,
};
use gang_scheduler::{
    AttemptUsage, CompletionStatus, DeclineReason, KillCause, RegisterError, RegistrationError,
    Termination, WorkerCompleted, WorkerEvent, WorkerExecuted, WorkerFailure, WorkerFailureCode,
    WorkerFailureDetail, WorkerKey, WorkerRegistration,
};
use gang_spi::{
    Authenticated, InputHydration, InputSource, PortError, Rejection, RetirementSupport,
    WorkerCacheStats,
};
use gang_types::{
    ActionEnvironment, ActionResources, AttemptId, AttemptIdError, Bytes, Ec2InstanceArn,
    FleetName, InstanceId, InstanceType, NonZeroBytes, NonZeroDuration, WorkerId,
};
use opentelemetry::KeyValue;
use opentelemetry::metrics::Counter;
use prost::Message as _;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::{Request, Response, Status, Streaming};

use crate::actor::{CompletionPayload, WorkerOutbound};
use crate::controller::{ControllerHandle, ControllerRegisterError};

/// Default application `KeepAlive` cadence advertised in `ControllerMessage::Registered` (2 s).
pub const DEFAULT_WORKER_KEEPALIVE_INTERVAL: NonZeroDuration = NonZeroDuration::from_secs(2);

/// Default timeout for receiving a worker's initial `WorkerMessage::Register` frame (10 s).
pub const DEFAULT_REGISTRATION_TIMEOUT: NonZeroDuration = NonZeroDuration::from_secs(10);

/// Minimum non-zero advertised `KeepAlive` cadence derived from `worker_timeout`.
const MIN_KEEPALIVE_INTERVAL: Duration = Duration::from_millis(1);

/// Upper bound on per-session cached `Executed` metadata awaiting its paired `Completed` frame.
const MAX_TRACKED_EXECUTED_META: usize = 4096;

/// Configuration for [`WorkerGrpcService`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerServiceConfig {
    /// Expected application `KeepAlive` interval advertised in `ControllerMessage::Registered`.
    pub keepalive_interval: NonZeroDuration,
    /// Maximum time allowed for the worker to send its initial `Register` frame.
    pub registration_timeout: NonZeroDuration,
    /// Largest blob this controller serves from its small-blob cache, advertised in
    /// `ControllerMessage::Registered`; zero when it keeps none.
    pub small_blob_max_bytes: u64,
    /// Largest `ResolveInputTree` response payload in bytes this controller serves from its
    /// small-blob cache; zero when unsupported or disabled.
    pub tree_resolve_max_bytes: u32,
}

impl Default for WorkerServiceConfig {
    fn default() -> Self {
        Self {
            keepalive_interval: DEFAULT_WORKER_KEEPALIVE_INTERVAL,
            registration_timeout: DEFAULT_REGISTRATION_TIMEOUT,
            small_blob_max_bytes: 0,
            tree_resolve_max_bytes: 0,
        }
    }
}

impl WorkerServiceConfig {
    /// Derives [`WorkerServiceConfig`] from `[server] worker_timeout`, advertising a `KeepAlive`
    /// cadence of at most `worker_timeout / 2` and two seconds, and bounding handshake wait by
    /// `worker_timeout`.
    #[must_use]
    pub fn from_worker_timeout(worker_timeout: NonZeroDuration) -> Self {
        let half = (worker_timeout.get() / 2)
            .max(MIN_KEEPALIVE_INTERVAL)
            .min(DEFAULT_WORKER_KEEPALIVE_INTERVAL.get());
        let keepalive_interval = NonZeroDuration::try_new(half).unwrap_or(worker_timeout);
        Self {
            keepalive_interval,
            registration_timeout: worker_timeout,
            small_blob_max_bytes: 0,
            tree_resolve_max_bytes: 0,
        }
    }

    /// Advertises the largest blob the controller's content store serves from memory.
    #[must_use]
    pub const fn with_small_blob_max_bytes(mut self, bytes: u64) -> Self {
        self.small_blob_max_bytes = bytes;
        self
    }

    /// Advertises the largest `ResolveInputTree` response payload the controller serves from its
    /// small-blob cache.
    #[must_use]
    pub const fn with_tree_resolve_max_bytes(mut self, bytes: u32) -> Self {
        self.tree_resolve_max_bytes = bytes;
        self
    }
}

/// `leadingterm.gang.worker.v1.WorkerService` gRPC server backed by [`ControllerHandle`].
#[derive(Clone)]
pub struct WorkerGrpcService {
    controller: ControllerHandle,
    config: WorkerServiceConfig,
    clock: Arc<dyn Clock>,
}

impl fmt::Debug for WorkerGrpcService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WorkerGrpcService")
            .field("controller", &self.controller)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl WorkerGrpcService {
    /// Creates a [`WorkerGrpcService`] backed by `controller` and `config` using [`SystemClock`].
    #[must_use]
    pub fn new(controller: ControllerHandle, config: WorkerServiceConfig) -> Self {
        Self::with_clock(controller, config, Arc::new(SystemClock::new()))
    }

    /// Creates a [`WorkerGrpcService`] with [`WorkerServiceConfig::default`] and [`SystemClock`].
    #[must_use]
    pub fn with_defaults(controller: ControllerHandle) -> Self {
        Self::new(controller, WorkerServiceConfig::default())
    }

    /// Creates a [`WorkerGrpcService`] with an explicit injectable [`Clock`] (for deterministic
    /// handshake timeout testing).
    #[must_use]
    pub fn with_clock(
        controller: ControllerHandle,
        config: WorkerServiceConfig,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            controller,
            config,
            clock,
        }
    }

    /// Returns the service's active [`WorkerServiceConfig`].
    #[must_use]
    pub const fn config(&self) -> WorkerServiceConfig {
        self.config
    }

    /// Wraps this service in a tonic [`WorkerServiceServer`].
    #[must_use]
    pub fn into_server(self) -> WorkerServiceServer<Self> {
        WorkerServiceServer::new(self)
    }
}

/// Converts a `worker.v1` [`proto::CacheStats`] message into [`WorkerCacheStats`].
#[must_use]
pub const fn cache_stats_from_proto(stats: proto::CacheStats) -> WorkerCacheStats {
    WorkerCacheStats {
        local_read_requests: stats.local_read_requests,
        local_read_bytes: stats.local_read_bytes,
        slow_read_requests: stats.slow_read_requests,
        slow_read_bytes: stats.slow_read_bytes,
        evictions: stats.evictions,
        evicted_bytes: stats.evicted_bytes,
        size_bytes: stats.size_bytes,
        budget_bytes: stats.budget_bytes,
    }
}

/// Per-attempt metadata captured from `WorkerMessage::Executed` and paired with its subsequent
/// `WorkerMessage::Completed` frame on the same session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExecutedMeta {
    timestamps: Option<(Timestamp, Timestamp)>,
    exit_code: i32,
    execution_error_code: Option<i32>,
}

/// Shared exact-once notifier ensuring [`ControllerHandle::worker_lost`] fires at most once across
/// the inbound reader task and outbound stream teardown paths.
pub(crate) struct WorkerLossGuard {
    controller: ControllerHandle,
    worker: WorkerKey,
    worker_id: WorkerId,
    runtime: tokio::runtime::Handle,
    lost_sent: AtomicBool,
}

impl WorkerLossGuard {
    pub(crate) const fn new(
        controller: ControllerHandle,
        worker: WorkerKey,
        worker_id: WorkerId,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        Self {
            controller,
            worker,
            worker_id,
            runtime,
            lost_sent: AtomicBool::new(false),
        }
    }

    /// Delivers [`ControllerHandle::worker_lost`] asynchronously if not already sent.
    pub(crate) async fn notify_lost(&self) {
        if !self.lost_sent.swap(true, Ordering::AcqRel) {
            tracing::debug!(
                worker_id = %self.worker_id,
                worker_index = self.worker.index(),
                worker_generation = self.worker.generation(),
                "notifying controller of worker session loss"
            );
            let _ = self.controller.worker_lost(self.worker).await;
        }
    }

    /// Delivers [`ControllerHandle::worker_lost`] from a synchronous [`Drop`] path by spawning on
    /// the captured Tokio runtime handle if not already sent.
    pub(crate) fn notify_lost_background(&self) {
        if !self.lost_sent.swap(true, Ordering::AcqRel) {
            tracing::debug!(
                worker_id = %self.worker_id,
                worker_index = self.worker.index(),
                worker_generation = self.worker.generation(),
                "spawning deferred worker_lost notification on session drop"
            );
            let controller = self.controller.clone();
            let worker = self.worker;
            self.runtime.spawn(async move {
                let _ = controller.worker_lost(worker).await;
            });
        }
    }
}

/// RAII guard owned by the outbound gRPC response stream: aborts the inbound reader task and
/// guarantees exact-once `worker_lost` delivery whenever the response stream finishes or drops.
pub(crate) struct SessionDropGuard {
    pub(crate) loss: Arc<WorkerLossGuard>,
    pub(crate) inbound_task: JoinHandle<()>,
}

impl Drop for SessionDropGuard {
    fn drop(&mut self) {
        self.inbound_task.abort();
        self.loss.notify_lost_background();
    }
}

/// Fallback drop guard inside the inbound reader task so even external cancellation triggers
/// exact-once `worker_lost`.
pub(crate) struct InboundDropGuard {
    pub(crate) loss: Arc<WorkerLossGuard>,
}

impl Drop for InboundDropGuard {
    fn drop(&mut self) {
        self.loss.notify_lost_background();
    }
}

struct OutboundState {
    initial_registered: Option<proto::ControllerMessage>,
    outbound_rx: mpsc::Receiver<WorkerOutbound>,
    protocol_error_rx: Option<oneshot::Receiver<Status>>,
    finished: bool,
    guard: SessionDropGuard,
}

enum NextOutbound {
    ProtocolError(Status),
    Directive(WorkerOutbound),
    Closed,
}

#[tonic::async_trait]
impl WorkerService for WorkerGrpcService {
    type ConnectStream = BoxStream<'static, Result<proto::ControllerMessage, Status>>;

    async fn connect(
        &self,
        request: Request<Streaming<proto::WorkerMessage>>,
    ) -> Result<Response<Self::ConnectStream>, Status> {
        let caller = request.extensions().get::<Authenticated>().cloned();
        let bound_instance = request.extensions().get::<Ec2InstanceArn>().cloned();
        let mut inbound = request.into_inner();
        let first_frame = self
            .clock
            .timeout(self.config.registration_timeout.get(), inbound.message())
            .await
            .map_err(|_| Status::deadline_exceeded("timed out waiting for initial Register frame"))?
            .map_err(|status| {
                tracing::debug!(%status, "worker stream failed before registration");
                status
            })?;

        let (register_proto, effective_max_inflight) = match first_frame {
            Some(proto::WorkerMessage {
                kind: Some(WorkerKind::Register(reg)),
                effective_max_inflight,
            }) => (reg, effective_max_inflight),
            Some(proto::WorkerMessage { kind: Some(_), .. }) => {
                return Err(Status::invalid_argument(
                    "first worker frame must be Register",
                ));
            }
            Some(proto::WorkerMessage { kind: None, .. }) => {
                return Err(Status::invalid_argument(
                    "first worker frame missing kind; expected Register",
                ));
            }
            None => {
                return Err(Status::invalid_argument(
                    "worker stream closed before sending Register",
                ));
            }
        };

        let retirement = if register_proto.retirement {
            RetirementSupport::Negotiated
        } else {
            RetirementSupport::Unsupported
        };
        let mut register_proto = register_proto;
        let admission = register_proto.admission.take();
        let registration = parse_register_frame(register_proto, effective_max_inflight)?;
        let proof = authenticate_instance(caller.as_ref(), bound_instance, &registration.instance)?;
        let role_only_expires = role_only_expiry(caller.as_ref(), proof.as_ref());
        let registered = self
            .controller
            .register_session(
                registration,
                retirement,
                admission,
                proof,
                role_only_expires,
            )
            .await
            .map_err(map_register_error)?;

        let runtime = tokio::runtime::Handle::current();
        let loss = Arc::new(WorkerLossGuard::new(
            self.controller.clone(),
            registered.key,
            registered.worker_id.clone(),
            runtime,
        ));
        let (protocol_error_tx, protocol_error_rx) = oneshot::channel();

        let inbound_task = tokio::spawn(run_inbound_loop(
            inbound,
            self.controller.clone(),
            registered.key,
            registered.worker_id.clone(),
            Arc::clone(&loss),
            protocol_error_tx,
        ));

        let initial_registered = proto::ControllerMessage {
            kind: Some(ControllerKind::Registered(proto::Registered {
                worker_id: registered.worker_id.as_str().to_owned(),
                keepalive_interval: Some(duration_to_proto(self.config.keepalive_interval.get())),
                leader_epoch: registered.leader_epoch,
                small_blob_max_bytes: self.config.small_blob_max_bytes,
                tree_resolve_max_bytes: self.config.tree_resolve_max_bytes,
            })),
        };

        let state = OutboundState {
            initial_registered: Some(initial_registered),
            outbound_rx: registered.outbound,
            protocol_error_rx: Some(protocol_error_rx),
            finished: false,
            guard: SessionDropGuard { loss, inbound_task },
        };

        let outbound_stream = stream::unfold(state, drive_outbound_step);
        Ok(Response::new(Box::pin(outbound_stream)))
    }
}

async fn drive_outbound_step(
    mut state: OutboundState,
) -> Option<(Result<proto::ControllerMessage, Status>, OutboundState)> {
    if state.finished {
        return None;
    }

    if let Some(registered) = state.initial_registered.take() {
        return Some((Ok(registered), state));
    }

    let next = poll_next_outbound(&mut state).await;
    match next {
        NextOutbound::ProtocolError(status) => {
            state.finished = true;
            state.guard.inbound_task.abort();
            state.guard.loss.notify_lost().await;
            Some((Err(status), state))
        }
        NextOutbound::Directive(directive) => Some((Ok(directive.into_proto()), state)),
        NextOutbound::Closed => {
            state.finished = true;
            state.guard.inbound_task.abort();
            state.guard.loss.notify_lost().await;
            None
        }
    }
}

async fn poll_next_outbound(state: &mut OutboundState) -> NextOutbound {
    loop {
        if let Some(ref mut err_rx) = state.protocol_error_rx {
            tokio::select! {
                biased;
                err = err_rx => {
                    state.protocol_error_rx = None;
                    if let Ok(status) = err {
                        return NextOutbound::ProtocolError(status);
                    }
                    // Inbound task exited without a protocol error; continue draining outbound_rx.
                }
                item = state.outbound_rx.recv() => {
                    return match item {
                        Some(directive) => NextOutbound::Directive(directive),
                        None => NextOutbound::Closed,
                    };
                }
            }
        } else {
            return match state.outbound_rx.recv().await {
                Some(directive) => NextOutbound::Directive(directive),
                None => NextOutbound::Closed,
            };
        }
    }
}

async fn run_inbound_loop(
    mut inbound: Streaming<proto::WorkerMessage>,
    controller: ControllerHandle,
    worker_key: WorkerKey,
    worker_id: WorkerId,
    loss: Arc<WorkerLossGuard>,
    protocol_error_tx: oneshot::Sender<Status>,
) {
    let _drop_guard = InboundDropGuard {
        loss: Arc::clone(&loss),
    };
    let mut executed_meta: HashMap<AttemptId, ExecutedMeta> = HashMap::new();
    let mut protocol_error_tx = Some(protocol_error_tx);
    let mut advertised_slots = None;

    loop {
        let frame = match inbound.message().await {
            Ok(Some(msg)) => msg,
            Ok(None) => {
                tracing::debug!(%worker_id, "worker inbound stream closed cleanly (EOF)");
                break;
            }
            Err(status) => {
                tracing::debug!(%worker_id, %status, "worker inbound stream ended with transport error");
                break;
            }
        };

        if let Some(slots) = frame.effective_max_inflight
            && advertised_slots != Some(slots)
            && matches!(frame.kind, Some(ref kind) if !matches!(kind, WorkerKind::Register(_) | WorkerKind::GoingAway(_)))
        {
            if controller
                .worker_event(worker_key, WorkerEvent::EffectiveSlots(slots))
                .await
                .is_err()
            {
                break;
            }
            advertised_slots = Some(slots);
        }
        let result = dispatch_inbound_frame(
            frame,
            &controller,
            worker_key,
            &worker_id,
            &mut executed_meta,
        )
        .await;

        match result {
            Ok(()) => {}
            Err(InboundError::Protocol(status)) => {
                tracing::warn!(%worker_id, %status, "closing worker session on protocol violation");
                if let Some(tx) = protocol_error_tx.take() {
                    let _ = tx.send(status);
                }
                break;
            }
            Err(InboundError::ControllerClosed) => {
                tracing::debug!(%worker_id, "controller closed while forwarding worker frame");
                break;
            }
        }
    }

    loss.notify_lost().await;
}

#[derive(Debug)]
enum InboundError {
    Protocol(Status),
    ControllerClosed,
}

async fn dispatch_inbound_frame(
    frame: proto::WorkerMessage,
    controller: &ControllerHandle,
    worker_key: WorkerKey,
    worker_id: &WorkerId,
    executed_meta: &mut HashMap<AttemptId, ExecutedMeta>,
) -> Result<(), InboundError> {
    let Some(kind) = frame.kind else {
        return Err(InboundError::Protocol(Status::invalid_argument(
            "WorkerMessage frame missing kind",
        )));
    };

    match kind {
        WorkerKind::Register(_) => Err(InboundError::Protocol(Status::invalid_argument(
            "duplicate Register frame on established worker session",
        ))),
        WorkerKind::Accept(accept) => {
            let attempt_id = parse_attempt_id(accept.attempt, "Accept.attempt")?;
            controller
                .worker_event(worker_key, WorkerEvent::Accept { attempt_id })
                .await
                .map_err(|_| InboundError::ControllerClosed)
        }
        WorkerKind::Decline(decline) => {
            let attempt_id = parse_attempt_id(decline.attempt, "Decline.attempt")?;
            let reason = parse_decline_reason(decline.reason)?;
            tracing::debug!(
                %worker_id,
                %attempt_id,
                ?reason,
                free_bytes = decline.free_bytes,
                "worker declined assigned attempt"
            );
            controller
                .worker_event(worker_key, WorkerEvent::Decline { attempt_id, reason })
                .await
                .map_err(|_| InboundError::ControllerClosed)
        }
        WorkerKind::Executed(executed) => {
            let (worker_executed, meta) = parse_executed_frame(executed)?;
            if executed_meta.len() < MAX_TRACKED_EXECUTED_META
                || executed_meta.contains_key(&worker_executed.attempt_id)
            {
                executed_meta.insert(worker_executed.attempt_id.clone(), meta);
            }
            controller
                .worker_event(worker_key, WorkerEvent::Executed(worker_executed))
                .await
                .map_err(|_| InboundError::ControllerClosed)
        }
        WorkerKind::Completed(completed) => {
            let (worker_completed, payload) =
                parse_reported_completion(completed, executed_meta, worker_id)?;
            controller
                .worker_event_with_completion(
                    worker_key,
                    WorkerEvent::Completed(worker_completed),
                    payload,
                )
                .await
                .map_err(|_| InboundError::ControllerClosed)
        }
        WorkerKind::KeepAlive(keep_alive) => {
            dispatch_keep_alive(keep_alive, controller, worker_key).await
        }
        WorkerKind::GoingAway(_) => controller
            .worker_event(worker_key, WorkerEvent::GoingAway)
            .await
            .map_err(|_| InboundError::ControllerClosed),
        WorkerKind::Retired(acknowledgment) => controller
            .worker_retired(worker_key, acknowledgment)
            .await
            .map_err(|_| InboundError::ControllerClosed),
    }
}

async fn dispatch_keep_alive(
    keep_alive: proto::KeepAlive,
    controller: &ControllerHandle,
    worker_key: WorkerKey,
) -> Result<(), InboundError> {
    let evacuation = crate::actor::reported_evacuation(keep_alive.evacuation());
    let cache = keep_alive.cache.map(cache_stats_from_proto);
    let memory_capacity = keep_alive.memory_capacity.map(Bytes::new);
    let inflight = keep_alive
        .inflight
        .into_iter()
        .map(|update| {
            Ok(gang_scheduler::AttemptUsageUpdate {
                attempt_id: parse_attempt_id(update.attempt, "AttemptUsageUpdate.attempt")?,
                cpu_millicores: update.observed_cpu_millicores,
                memory: Bytes::new(update.working_set_memory_bytes),
            })
        })
        .collect::<Result<Vec<_>, InboundError>>()?;
    let report = keep_alive
        .load
        .as_ref()
        .map(worker_load)
        .transpose()
        .map_err(|err| {
            InboundError::Protocol(Status::invalid_argument(format!(
                "AttemptCpu.attempt: {err}"
            )))
        })?;
    let (load, attempt_cpu) = report.map_or((None, None), |report| {
        (Some(report.load), report.attempt_cpu)
    });
    if evacuation.is_some() || keep_alive.admission.is_some() {
        controller
            .report_worker_admission(worker_key, evacuation, keep_alive.admission)
            .await
            .map_err(|_| InboundError::ControllerClosed)?;
    }
    controller
        .worker_event(
            worker_key,
            WorkerEvent::KeepAlive {
                cache,
                memory_capacity,
                load,
                attempt_cpu,
                inflight,
            },
        )
        .await
        .map_err(|_| InboundError::ControllerClosed)
}

/// A worker's load report as the scheduler reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadReport {
    /// The pool-wide and per-tier figures.
    pub load: gang_scheduler::WorkerLoadSnapshot,
    /// What each running attempt used, or `None` from a worker that does not list them.
    pub attempt_cpu: Option<Vec<gang_scheduler::AttemptCpuReport>>,
}

/// Converts a worker's load report into what the scheduler reads.
///
/// # Errors
///
/// Returns [`AttemptIdError`] if the report names an attempt with a malformed identifier.
pub fn worker_load(load: &proto::WorkerLoad) -> Result<LoadReport, AttemptIdError> {
    let tier_load = |load: proto::TierCpuLoad| gang_scheduler::TierCpuLoad {
        observed_millicores: load.observed_millicores,
        saturated: load.saturated,
        elastic_millicores: load.elastic_millicores,
        cpu_psi_percent: load
            .cpu_psi_percent
            .filter(|&percent| percent <= 100)
            .and_then(|percent| u8::try_from(percent).ok()),
    };
    let attempt_cpu = load
        .attempt_cpu
        .as_ref()
        .map(|report| {
            report
                .attempts
                .iter()
                .map(|attempt| {
                    Ok(gang_scheduler::AttemptCpuReport {
                        attempt_id: AttemptId::try_new(attempt.attempt.clone())?,
                        millicores: attempt.millicores,
                        starved: attempt.starved,
                    })
                })
                .collect::<Result<Vec<_>, AttemptIdError>>()
        })
        .transpose()?;
    Ok(LoadReport {
        load: gang_scheduler::WorkerLoadSnapshot {
            observed_cpu_millicores: load.observed_cpu_millicores,
            non_guaranteed_observed_cpu_millicores: load.non_guaranteed_observed_cpu_millicores,
            cpu_psi_percent: load.cpu_psi_percent,
            cpu_saturated: load.cpu_saturated,
            reclaimable_cpu_millicores: load.reclaimable_cpu_millicores,
            sample_seq: load.sample_seq,
            unattributed_cpu_millicores: load
                .attempt_cpu
                .as_ref()
                .map_or(0, |report| report.unattributed_cpu_millicores),
            higher_tier_cpu: load
                .gate_cpu
                .zip(load.interactive_cpu)
                .map(|(gate, interactive)| {
                    gang_scheduler::HigherTierCpuLoad::new(tier_load(gate), tier_load(interactive))
                }),
        },
        attempt_cpu,
    })
}

fn parse_reported_completion(
    completed: proto::Completed,
    executed_meta: &mut HashMap<AttemptId, ExecutedMeta>,
    worker_id: &WorkerId,
) -> Result<(WorkerCompleted, CompletionPayload), InboundError> {
    let input_fetch = completed.input_fetch;
    let completion_code = match completed.outcome.as_ref() {
        Some(CompletedOutcome::Status(status)) => status.code,
        _ => RpcCode::Ok as i32,
    };
    let mut parsed = parse_completed_frame(completed, executed_meta)?;
    if let Some(stats) = input_fetch {
        let remote_source = proto::InputFetchSource::try_from(stats.remote_source)
            .map_or("UNKNOWN", |source| source.as_str_name());
        tracing::info!(
            %worker_id,
            attempt_id = %parsed.0.attempt_id,
            elapsed_millis = stats.elapsed_millis,
            local_blobs = stats.local_blobs,
            local_bytes = stats.local_bytes,
            remote_blobs = stats.remote_blobs,
            remote_bytes = stats.remote_bytes,
            relayed_blobs = stats.relayed_blobs,
            relayed_bytes = stats.relayed_bytes,
            tree_levels = stats.tree_levels,
            tree_wait_micros = stats.tree_wait_micros,
            dir_cache_hits = stats.dir_cache_hits,
            dir_disk_hits = stats.dir_disk_hits,
            dir_relayed = stats.dir_relayed,
            dir_s3 = stats.dir_s3,
            remote_source,
            completion_code,
            executed_exit_code = parsed.0.execution_timestamps.map(|_| parsed.1.exit_code),
            "worker input hydration finished"
        );
        parsed.1.input_fetch = Some(InputHydration {
            elapsed_millis: stats.elapsed_millis,
            local_blobs: stats.local_blobs,
            local_bytes: stats.local_bytes,
            remote_blobs: stats.remote_blobs,
            remote_bytes: stats.remote_bytes,
            relayed_blobs: stats.relayed_blobs,
            relayed_bytes: stats.relayed_bytes,
            source: match proto::InputFetchSource::try_from(stats.remote_source) {
                Ok(proto::InputFetchSource::Direct) => InputSource::Direct,
                Ok(proto::InputFetchSource::Controller) => InputSource::Controller,
                _ => InputSource::Unknown,
            },
        });
    }
    Ok(parsed)
}

#[derive(Debug, thiserror::Error)]
#[error("worker certificate does not identify the registered instance")]
struct WorkerInstanceMismatch;

pub(crate) fn authenticate_instance(
    caller: Option<&Authenticated>,
    bound_instance: Option<Ec2InstanceArn>,
    instance: &InstanceId,
) -> Result<Option<(Ec2InstanceArn, Timestamp)>, Status> {
    let Some(caller) = caller else {
        return Ok(None);
    };
    match (bound_instance, caller.valid_until) {
        (Some(arn), Some(expires)) if arn.instance() == instance => Ok(Some((arn, expires))),
        (Some(_), _) => {
            static MISMATCHES: LazyLock<Counter<u64>> = LazyLock::new(|| {
                opentelemetry::global::meter("gang.control")
                    .u64_counter("gang.control.worker.identity_mismatches")
                    .build()
            });
            MISMATCHES.add(1, &[KeyValue::new("reason", "register")]);
            tracing::warn!("worker registration rejected: invalid instance proof");
            Err(Status::permission_denied(
                WorkerInstanceMismatch.to_string(),
            ))
        }
        (None, _) => Ok(None),
    }
}

pub(crate) fn role_only_expiry(
    caller: Option<&Authenticated>,
    proof: Option<&(Ec2InstanceArn, Timestamp)>,
) -> Option<Timestamp> {
    if proof.is_some() {
        None
    } else {
        caller.and_then(|caller| caller.valid_until)
    }
}

fn parse_register_frame(
    reg: proto::Register,
    effective_max_inflight: Option<u32>,
) -> Result<WorkerRegistration, Status> {
    let instance = InstanceId::try_new(reg.instance)
        .map_err(|err| Status::invalid_argument(format!("invalid register.instance: {err}")))?;
    let fleet = FleetName::try_new(reg.fleet)
        .map_err(|err| Status::invalid_argument(format!("invalid register.fleet: {err}")))?;
    let instance_type = if reg.instance_type.is_empty() {
        None
    } else {
        let instance_type = InstanceType::try_new(reg.instance_type).map_err(|err| {
            Status::invalid_argument(format!("invalid register.instance_type: {err}"))
        })?;
        Some(Arc::new(instance_type))
    };
    if reg.gang_version.is_empty() {
        return Err(Status::invalid_argument(
            "register.gang_version must not be empty",
        ));
    }

    let mut properties = BTreeMap::new();
    for (key, value) in reg.properties {
        if key.is_empty() {
            return Err(Status::invalid_argument(
                "register.properties must not contain an empty key",
            ));
        }
        properties.insert(key, value);
    }

    let capacity = parse_resources(reg.capacity, "register.capacity")?;
    let ceilings = parse_resources(reg.ceilings, "register.ceilings")?;
    let max_inflight = NonZeroU32::new(reg.max_inflight);
    let environment = reg
        .environment
        .map(|env| {
            ActionEnvironment::try_from(env.identity).map_err(|err| {
                Status::invalid_argument(format!("invalid register.environment: {err}"))
            })
        })
        .transpose()?;

    let mut uuid_bytes = [0_u8; 16];
    getrandom::fill(&mut uuid_bytes)
        .map_err(|err| Status::internal(format!("failed to read OS entropy: {err}")))?;

    Ok(WorkerRegistration {
        instance: Arc::new(instance),
        instance_type,
        fleet,
        gang_version: reg.gang_version,
        properties,
        capacity,
        ceilings,
        max_inflight,
        effective_max_inflight,
        single_use: reg.single_use,
        environment,
        uuid_bytes,
    })
}

fn parse_resources(
    proto_res: Option<proto::Resources>,
    field: &'static str,
) -> Result<ActionResources, Status> {
    let res = proto_res.ok_or_else(|| Status::invalid_argument(format!("missing {field}")))?;
    if res.cpu_millicores == 0 || res.memory_bytes == 0 || res.disk_bytes == 0 {
        return Err(Status::invalid_argument(format!(
            "{field} must declare non-zero cpu_millicores, memory_bytes, and disk_bytes"
        )));
    }
    Ok(ActionResources {
        cpu_millicores: res.cpu_millicores,
        memory: Bytes::new(res.memory_bytes),
        disk: Bytes::new(res.disk_bytes),
    })
}

/// The text a worker session without irreversible retirement is refused with.
const RETIREMENT_UNSUPPORTED_MESSAGE: &str =
    "worker does not negotiate irreversible retirement; upgrade it to v0.4.10 or later";

pub(crate) fn map_register_error(err: ControllerRegisterError) -> Status {
    match err {
        ControllerRegisterError::Closed => Status::unavailable("controller is shutting down"),
        ControllerRegisterError::Admission(PortError::Rejected {
            reason: Rejection::RetirementUnsupported,
            ..
        }) => Status::failed_precondition(RETIREMENT_UNSUPPORTED_MESSAGE),
        ControllerRegisterError::Admission(PortError::Rejected { .. }) => {
            Status::permission_denied("worker admission rejected")
        }
        ControllerRegisterError::Admission(error) => {
            tracing::debug!(%error, "worker admission unavailable");
            Status::unavailable("worker admission unavailable")
        }
        ControllerRegisterError::Register(RegisterError::HandingOff) => {
            Status::failed_precondition("controller is handing off leadership")
        }
        ControllerRegisterError::Register(RegisterError::Registration(reg_err)) => match reg_err {
            RegistrationError::UnknownFleet { .. } | RegistrationError::InvalidWorkerId(_) => {
                Status::invalid_argument(reg_err.to_string())
            }
            RegistrationError::DuplicateWorkerId { .. } => {
                Status::already_exists(reg_err.to_string())
            }
            RegistrationError::SlabFull => Status::resource_exhausted(reg_err.to_string()),
        },
    }
}

fn parse_attempt_id(raw: String, field: &'static str) -> Result<AttemptId, InboundError> {
    AttemptId::try_new(raw)
        .map_err(|err| InboundError::Protocol(Status::invalid_argument(format!("{field}: {err}"))))
}

fn parse_decline_reason(raw: i32) -> Result<DeclineReason, InboundError> {
    match proto::DeclineReason::try_from(raw) {
        Ok(proto::DeclineReason::DiskShortage) => Ok(DeclineReason::DiskShortage),
        Ok(proto::DeclineReason::Draining) => Ok(DeclineReason::Draining),
        Ok(proto::DeclineReason::CpuPressure) => Ok(DeclineReason::CpuPressure),
        Ok(proto::DeclineReason::Unspecified) => Err(InboundError::Protocol(
            Status::invalid_argument("Decline.reason must not be DECLINE_REASON_UNSPECIFIED"),
        )),
        Err(_) => Err(InboundError::Protocol(Status::invalid_argument(format!(
            "unknown Decline.reason {raw}"
        )))),
    }
}

fn parse_executed_frame(
    executed: proto::Executed,
) -> Result<(WorkerExecuted, ExecutedMeta), InboundError> {
    let attempt_id = parse_attempt_id(executed.attempt, "Executed.attempt")?;
    let started_proto = executed.started.as_ref();
    let finished_proto = executed.finished.as_ref();
    let timestamps = parse_timestamp_pair(started_proto, finished_proto);
    let wall_time = wall_duration_between(started_proto, finished_proto).unwrap_or(Duration::ZERO);

    let (peak_memory, peak_disk, cpu_time, cpu_pressure, io_pressure, cpu_starved, oom_kills) =
        match executed.usage {
            Some(usage) => (
                usage.peak_memory_bytes.map(Bytes::new),
                usage.peak_disk_bytes.map(Bytes::new),
                usage.cpu_time.as_ref().and_then(proto_to_duration),
                usage.cpu_pressure.as_ref().and_then(proto_to_duration),
                usage.io_pressure.as_ref().and_then(proto_to_duration),
                usage.cpu_starved,
                usage.oom_kills,
            ),
            None => (None, None, None, None, None, false, 0),
        };

    let termination = parse_termination(executed.kill.as_ref(), &attempt_id, oom_kills)?;
    let execution_error_code = executed
        .status
        .as_ref()
        .map(|status| status.code)
        .filter(|&code| code != 0);

    let worker_executed = WorkerExecuted {
        attempt_id,
        usage: AttemptUsage {
            peak_memory,
            peak_disk,
            cpu_time,
            cpu_pressure,
            io_pressure,
            cpu_starved,
            wall_time,
            oom_kills,
        },
        termination,
        side_channel_memory_failure: false,
    };
    let meta = ExecutedMeta {
        timestamps,
        exit_code: executed.exit_code,
        execution_error_code,
    };
    Ok((worker_executed, meta))
}

#[cfg(test)]
pub(crate) fn decode_executed_termination(
    executed: &proto::Executed,
) -> Result<Termination, String> {
    let attempt_id = AttemptId::try_new(executed.attempt.clone())
        .map_err(|err| format!("Executed.attempt: {err}"))?;
    let oom_kills = executed.usage.as_ref().map_or(0, |usage| usage.oom_kills);
    parse_termination(executed.kill.as_ref(), &attempt_id, oom_kills)
        .map_err(|err| format!("{err:?}"))
}

fn parse_termination(
    kill: Option<&proto::Kill>,
    attempt_id: &AttemptId,
    oom_kills: u64,
) -> Result<Termination, InboundError> {
    let Some(kill) = kill else {
        return Ok(Termination::Exited);
    };
    if !kill.attempt.is_empty() && kill.attempt != attempt_id.as_str() {
        return Err(InboundError::Protocol(Status::invalid_argument(
            "Executed.kill.attempt does not match Executed.attempt",
        )));
    }
    let reason = proto::KillReason::try_from(kill.reason).map_err(|_| {
        InboundError::Protocol(Status::invalid_argument(format!(
            "unknown Executed.kill.reason {}",
            kill.reason
        )))
    })?;
    match reason {
        proto::KillReason::Unspecified => Err(InboundError::Protocol(Status::invalid_argument(
            "Executed.kill.reason must not be KILL_REASON_UNSPECIFIED",
        ))),
        proto::KillReason::Memory => {
            if oom_kills > 0 {
                Ok(Termination::Killed(KillCause::Oom))
            } else {
                Ok(Termination::Killed(KillCause::MemoryPressure))
            }
        }
        proto::KillReason::DiskPressure => Ok(Termination::Killed(KillCause::DiskPressure)),
        proto::KillReason::DiskLimit => Ok(Termination::Killed(KillCause::SoftDisk)),
        proto::KillReason::Cancelled => Ok(Termination::Cancelled),
        proto::KillReason::DeadlineExceeded | proto::KillReason::Timeout => {
            Ok(Termination::DeadlineExceeded)
        }
    }
}

fn parse_completed_frame(
    completed: proto::Completed,
    executed_meta: &mut HashMap<AttemptId, ExecutedMeta>,
) -> Result<(WorkerCompleted, CompletionPayload), InboundError> {
    let attempt_id = parse_attempt_id(completed.attempt, "Completed.attempt")?;
    let meta = executed_meta.remove(&attempt_id);

    let Some(outcome) = completed.outcome else {
        return Err(InboundError::Protocol(Status::invalid_argument(
            "Completed frame missing outcome",
        )));
    };

    match outcome {
        CompletedOutcome::Result(action_result) => {
            let execution_timestamps = meta
                .and_then(|m| m.timestamps)
                .or_else(|| action_result_timestamps(&action_result));
            let exit_code = action_result.exit_code;
            let execution_error_code = meta.and_then(|m| m.execution_error_code);
            let worker_completed = WorkerCompleted {
                attempt_id,
                status: CompletionStatus::Ok,
                execution_timestamps,
            };
            let payload = CompletionPayload {
                result: Some(action_result),
                exit_code,
                error: execution_error_code.is_some(),
                execution_error_code,
                input_fetch: None,
            };
            Ok((worker_completed, payload))
        }
        CompletedOutcome::Status(rpc_status) => {
            let execution_timestamps = meta.and_then(|m| m.timestamps);
            let exit_code = meta.map_or(0, |m| m.exit_code);
            let worker_completed = WorkerCompleted {
                attempt_id,
                status: decode_worker_status(rpc_status),
                execution_timestamps,
            };
            let payload = CompletionPayload {
                result: None,
                exit_code,
                error: true,
                execution_error_code: meta.and_then(|m| m.execution_error_code),
                input_fetch: None,
            };
            Ok((worker_completed, payload))
        }
    }
}

const WORKER_ERROR_DOMAIN: &str = "gang.worker";

#[derive(Clone, Copy)]
pub(super) enum CapacityFailure {
    DiskShortage,
    #[cfg(any(target_os = "linux", test))]
    VfsLeaseBudget,
}

impl CapacityFailure {
    const fn reason(self) -> &'static str {
        match self {
            Self::DiskShortage => "DISK_SHORTAGE",
            #[cfg(any(target_os = "linux", test))]
            Self::VfsLeaseBudget => "VFS_LEASE_BUDGET",
        }
    }

    pub(super) fn status(self) -> RpcStatus {
        let message = match self {
            Self::DiskShortage => "worker scratch volume is out of space",
            #[cfg(any(target_os = "linux", test))]
            Self::VfsLeaseBudget => "attempt VFS lease budget exhausted",
        };
        RpcStatus {
            code: RpcCode::ResourceExhausted as i32,
            message: message.to_owned(),
            details: vec![crate::any::pack(&ErrorInfo {
                reason: self.reason().to_owned(),
                domain: WORKER_ERROR_DOMAIN.to_owned(),
                ..ErrorInfo::default()
            })],
        }
    }

    fn matches(self, detail: &prost_types::Any) -> bool {
        crate::any::is::<ErrorInfo>(detail)
            && ErrorInfo::decode(detail.value.as_slice()).is_ok_and(|info| {
                info.domain == WORKER_ERROR_DOMAIN && info.reason == self.reason()
            })
    }
}

pub(super) const fn worker_failure_rpc_code(code: WorkerFailureCode) -> i32 {
    match code {
        WorkerFailureCode::DiskShortage => RpcCode::ResourceExhausted as i32,
        WorkerFailureCode::Retryable(code) | WorkerFailureCode::Permanent(code) => code,
    }
}

pub(super) fn decode_worker_status(mut status: RpcStatus) -> CompletionStatus {
    let code = match RpcCode::try_from(status.code) {
        Ok(RpcCode::Ok) | Err(_) => {
            tracing::warn!(
                code = status.code,
                "malformed worker completion status code; treating as UNKNOWN"
            );
            RpcCode::Unknown
        }
        Ok(code) => code,
    };
    status.code = code as i32;
    if code == RpcCode::ResourceExhausted
        && let Some(required) = status
            .details
            .iter()
            .find(|detail| crate::any::is::<proto::AttemptScratchQuota>(detail))
            .and_then(|detail| proto::AttemptScratchQuota::decode(detail.value.as_slice()).ok())
            .and_then(|quota| NonZeroBytes::new(Bytes::new(quota.required_bytes)))
    {
        return CompletionStatus::ScratchQuota(required);
    }
    let digests = gang_reapi::extract_missing_blobs(&status);
    let failure = WorkerFailure {
        code: match code {
            RpcCode::ResourceExhausted
                if status
                    .details
                    .iter()
                    .any(|detail| CapacityFailure::DiskShortage.matches(detail)) =>
            {
                WorkerFailureCode::DiskShortage
            }
            RpcCode::InvalidArgument
            | RpcCode::FailedPrecondition
            | RpcCode::DataLoss
            | RpcCode::OutOfRange
            | RpcCode::Unimplemented => WorkerFailureCode::Permanent(status.code),
            _ => WorkerFailureCode::Retryable(status.code),
        },
        message: if status.message.is_empty() {
            format!(
                "worker completed attempt with status {}",
                code.as_str_name()
            )
        } else {
            status.message
        },
        details: status
            .details
            .into_iter()
            .filter(|detail| !crate::any::is::<proto::AttemptScratchQuota>(detail))
            .map(|detail| WorkerFailureDetail {
                type_url: detail.type_url,
                value: detail.value,
            })
            .collect(),
    };
    if digests.is_empty() {
        CompletionStatus::Failed(failure)
    } else {
        CompletionStatus::MissingBlobs { digests, failure }
    }
}

fn action_result_timestamps(result: &ActionResult) -> Option<(Timestamp, Timestamp)> {
    let meta = result.execution_metadata.as_ref()?;
    parse_timestamp_pair(
        meta.execution_start_timestamp.as_ref(),
        meta.execution_completed_timestamp.as_ref(),
    )
}

fn parse_timestamp_pair(
    started: Option<&prost_types::Timestamp>,
    finished: Option<&prost_types::Timestamp>,
) -> Option<(Timestamp, Timestamp)> {
    let start = proto_to_timestamp(started?)?;
    let end = proto_to_timestamp(finished?)?;
    (end >= start).then_some((start, end))
}

fn proto_to_timestamp(ts: &prost_types::Timestamp) -> Option<Timestamp> {
    if ts.seconds < 0 || !(0..1_000_000_000).contains(&ts.nanos) {
        return None;
    }
    let secs = u64::try_from(ts.seconds).ok()?;
    let nanos = u64::try_from(ts.nanos).ok()?;
    let millis = secs.checked_mul(1_000)?.checked_add(nanos / 1_000_000)?;
    Some(Timestamp::from_unix_millis(millis))
}

fn wall_duration_between(
    started: Option<&prost_types::Timestamp>,
    finished: Option<&prost_types::Timestamp>,
) -> Option<Duration> {
    let start_ns = proto_timestamp_nanos(started?)?;
    let end_ns = proto_timestamp_nanos(finished?)?;
    let diff = end_ns.checked_sub(start_ns)?;
    let secs = u64::try_from(diff / 1_000_000_000).ok()?;
    let nanos = u32::try_from(diff % 1_000_000_000).ok()?;
    Some(Duration::new(secs, nanos))
}

fn proto_timestamp_nanos(ts: &prost_types::Timestamp) -> Option<u128> {
    if ts.seconds < 0 || !(0..1_000_000_000).contains(&ts.nanos) {
        return None;
    }
    let secs = u128::try_from(ts.seconds).ok()?;
    let nanos = u128::try_from(ts.nanos).ok()?;
    secs.checked_mul(1_000_000_000)?.checked_add(nanos)
}

fn proto_to_duration(duration: &prost_types::Duration) -> Option<Duration> {
    if duration.seconds < 0 || !(0..1_000_000_000).contains(&duration.nanos) {
        return None;
    }
    let secs = u64::try_from(duration.seconds).ok()?;
    let nanos = u32::try_from(duration.nanos).ok()?;
    Some(Duration::new(secs, nanos))
}

fn duration_to_proto(duration: Duration) -> prost_types::Duration {
    let seconds = i64::try_from(duration.as_secs()).unwrap_or(i64::MAX);
    let nanos = i32::try_from(duration.subsec_nanos()).unwrap_or(999_999_999);
    prost_types::Duration { seconds, nanos }
}

#[cfg(test)]
mod tests {
    #[test]
    fn retirement_refusal_is_a_failed_precondition_with_the_upgrade_message() {
        let status = super::map_register_error(ControllerRegisterError::Admission(
            PortError::refused(Rejection::RetirementUnsupported),
        ));
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), super::RETIREMENT_UNSUPPORTED_MESSAGE);
    }

    /// The fields of the events one test logs, by name.
    #[derive(Clone, Default)]
    struct Logged(Arc<parking_lot::Mutex<Vec<HashMap<&'static str, String>>>>);

    struct Fields(HashMap<&'static str, String>);

    impl tracing::field::Visit for Fields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name(), format!("{value:?}"));
        }
    }

    impl tracing::Subscriber for Logged {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = Fields(HashMap::new());
            event.record(&mut fields);
            self.0.lock().push(fields.0);
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[test]
    fn the_log_line_of_an_attempts_input_hydration_carries_its_tree_levels_and_wait() -> TestResult
    {
        let logged = Logged::default();
        let completed = proto::Completed {
            attempt: "00000000-0000-4000-8000-000000000001".to_owned(),
            outcome: Some(CompletedOutcome::Result(ActionResult::default())),
            input_fetch: Some(proto::InputFetchStats {
                elapsed_millis: 104,
                relayed_blobs: 12,
                tree_levels: 11,
                tree_wait_micros: 93_500,
                dir_cache_hits: 4,
                dir_disk_hits: 3,
                dir_relayed: 2,
                dir_s3: 1,
                ..proto::InputFetchStats::default()
            }),
        };
        let worker = WorkerId::try_new("inst-log-00000000-0000-4000-8000-000000000001")?;

        let parsed = gang_testkit::with_subscriber(logged.clone(), || {
            super::parse_reported_completion(completed, &mut HashMap::new(), &worker)
        });
        parsed.map_err(|error| format!("{error:?}"))?;

        let lines = logged.0.lock();
        let line = lines
            .iter()
            .find(|fields| {
                fields
                    .get("message")
                    .is_some_and(|message| message.contains("input hydration finished"))
            })
            .ok_or("the line was logged")?;
        assert_eq!(line["tree_levels"], "11");
        assert_eq!(line["tree_wait_micros"], "93500");
        assert_eq!(line["relayed_blobs"], "12");
        assert_eq!(line["dir_cache_hits"], "4");
        assert_eq!(line["dir_disk_hits"], "3");
        assert_eq!(line["dir_relayed"], "2");
        assert_eq!(line["dir_s3"], "1");
        Ok(())
    }

    #[test]
    fn legacy_input_fetch_stats_without_dir_fields_decode_and_log_as_zero() -> TestResult {
        use prost::Message as _;

        // Encode only legacy fields (tag 1: elapsed_millis=42, tag 9: tree_levels=2).
        let wire = proto::InputFetchStats {
            elapsed_millis: 42,
            tree_levels: 2,
            ..proto::InputFetchStats::default()
        }
        .encode_to_vec();
        let decoded = proto::InputFetchStats::decode(wire.as_slice())?;
        assert_eq!(
            (
                decoded.dir_cache_hits,
                decoded.dir_disk_hits,
                decoded.dir_relayed,
                decoded.dir_s3
            ),
            (0, 0, 0, 0)
        );

        let logged = Logged::default();
        let completed = proto::Completed {
            attempt: "00000000-0000-4000-8000-000000000002".to_owned(),
            outcome: Some(CompletedOutcome::Result(ActionResult::default())),
            input_fetch: Some(decoded),
        };
        let worker = WorkerId::try_new("inst-log-00000000-0000-4000-8000-000000000002")?;
        let parsed = gang_testkit::with_subscriber(logged.clone(), || {
            super::parse_reported_completion(completed, &mut HashMap::new(), &worker)
        });
        parsed.map_err(|error| format!("{error:?}"))?;

        let lines = logged.0.lock();
        let line = lines
            .iter()
            .find(|fields| {
                fields
                    .get("message")
                    .is_some_and(|message| message.contains("input hydration finished"))
            })
            .ok_or("the line was logged")?;
        assert_eq!(line["dir_cache_hits"], "0");
        assert_eq!(line["dir_disk_hits"], "0");
        assert_eq!(line["dir_relayed"], "0");
        assert_eq!(line["dir_s3"], "0");
        Ok(())
    }

    #[tokio::test]
    async fn unmanaged_controller_registers_unnegotiated_session() -> TestResult {
        let (controller, task) = spawn_controller(
            make_scheduler(test_policy()),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );
        controller
            .register_session(
                parse_register_frame(sample_register("unmanaged"), None)?,
                RetirementSupport::Unsupported,
                None,
                None,
                None,
            )
            .await?;
        controller.shutdown().await?;
        task.await?;
        Ok(())
    }

    #[test]
    fn worker_load_keeps_zero_tier_pressure_and_drops_invalid_percentages() {
        let report = super::worker_load(&proto::WorkerLoad {
            gate_cpu: Some(proto::TierCpuLoad {
                cpu_psi_percent: Some(0),
                ..proto::TierCpuLoad::default()
            }),
            interactive_cpu: Some(proto::TierCpuLoad {
                cpu_psi_percent: Some(101),
                ..proto::TierCpuLoad::default()
            }),
            ..proto::WorkerLoad::default()
        })
        .expect("report");
        assert_eq!(
            report.attempt_cpu, None,
            "a worker without the list sends none"
        );
        let sample = report.load;
        let gate = gang_scheduler::TierCpuLoad {
            observed_millicores: 0,
            saturated: false,
            elastic_millicores: 0,
            cpu_psi_percent: Some(0),
        };
        let interactive = gang_scheduler::TierCpuLoad {
            cpu_psi_percent: None,
            ..gate
        };
        assert_eq!(
            sample.higher_tier_cpu,
            Some(gang_scheduler::HigherTierCpuLoad::new(gate, interactive))
        );
    }

    #[test]
    fn worker_load_carries_each_attempts_cpu_and_what_belongs_to_none() {
        let report = super::worker_load(&proto::WorkerLoad {
            attempt_cpu: Some(proto::AttemptCpuReport {
                attempts: vec![proto::AttemptCpu {
                    attempt: "attempt-one".to_owned(),
                    millicores: 1_200,
                    starved: true,
                }],
                unattributed_cpu_millicores: 340,
            }),
            ..proto::WorkerLoad::default()
        })
        .expect("report");
        assert_eq!(report.load.unattributed_cpu_millicores, 340);
        assert_eq!(
            report.attempt_cpu,
            Some(vec![gang_scheduler::AttemptCpuReport {
                attempt_id: AttemptId::try_new("attempt-one").expect("id"),
                millicores: 1_200,
                starved: true,
            }])
        );
        let malformed = super::worker_load(&proto::WorkerLoad {
            attempt_cpu: Some(proto::AttemptCpuReport {
                attempts: vec![proto::AttemptCpu::default()],
                unattributed_cpu_millicores: 0,
            }),
            ..proto::WorkerLoad::default()
        });
        assert!(
            malformed.is_err(),
            "an attempt without an identifier is a protocol error"
        );
    }

    #[test]
    fn bound_worker_cannot_register_another_instance() -> gang_testkit::TestResult {
        let instance = gang_types::Ec2InstanceArn::try_from(
            "arn:aws:ec2:us-east-1:123456789012:instance/i-1234abcd",
        )?;
        let identity = gang_types::Identity::new(
            gang_types::ProviderName::try_new("aws")?,
            gang_types::Principal::try_new("arn:aws:iam::123456789012:role/worker")?,
        );
        let expires = gang_clock::Timestamp::from_unix_millis(10_000);
        let caller = gang_spi::Authenticated {
            identity: std::sync::Arc::new(identity),
            valid_until: Some(expires),
        };
        let foreign = gang_types::InstanceId::try_new("i-8765abcd")?;
        assert_eq!(
            super::authenticate_instance(Some(&caller), Some(instance.clone()), &foreign)
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            super::authenticate_instance(Some(&caller), None, &foreign)?,
            None
        );
        assert_eq!(
            super::authenticate_instance(
                Some(&caller),
                Some(instance.clone()),
                instance.instance()
            )?,
            Some((instance, expires))
        );
        Ok(())
    }

    #[test]
    fn keepalive_interval_is_bounded_by_two_seconds_and_worker_timeout() {
        use super::WorkerServiceConfig;
        use gang_types::NonZeroDuration;
        use std::time::Duration;

        assert_eq!(
            WorkerServiceConfig::from_worker_timeout(NonZeroDuration::from_secs(30))
                .keepalive_interval
                .get(),
            Duration::from_secs(2)
        );
        assert_eq!(
            WorkerServiceConfig::from_worker_timeout(NonZeroDuration::from_secs(2))
                .keepalive_interval
                .get(),
            Duration::from_secs(1)
        );
    }
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::num::{NonZeroU32, NonZeroUsize};
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes as RawBytes;
    use futures::stream;
    use gang_clock::{SystemClock, TestClock, Timestamp};
    use gang_config::{ActionsConfig, WholeKib};
    use gang_reapi::build::bazel::remote::execution::v2::ActionResult;
    use gang_reapi::leadingterm::gang::worker::v1 as proto;
    use gang_reapi::leadingterm::gang::worker::v1::worker_service_client::WorkerServiceClient;
    use gang_scheduler::{AdmissionRequest, Learned, OperationUpdate, Scheduler, SchedulerPolicy};
    use gang_spi::{
        ContentStore, ControllerDrain, Observation, ObservationSink, Observations, Origin,
        SchedulerSnapshot, WorkerCacheStats,
    };
    use gang_testkit::TestResult;
    use gang_types::{
        BuildId, BuildKey, Bytes, Digest, FleetActionPolicy, FleetCatalog, FleetName,
        FleetProperties, Identity, InstanceId, InvocationId, Isa, Mnemonic, NonZeroBytes,
        Principal, ProviderName, Resources, SourceId, TargetLabel, property,
    };
    use tokio::net::TcpListener;
    use tokio::sync::{Notify, mpsc};
    use tonic::Code;
    use tonic::transport::{Endpoint, Server};

    use super::*;
    use crate::actor::{ActorConfig, ControllerRuntime, ExecuteSpec, InlineActionPayload};
    use crate::controller::{LearnedSlot, spawn_controller};
    use crate::worker_session::{
        ConnectError, ConnectedChannel, SessionConfig, SessionConnector, SessionEvent,
        SessionOutbound, run_session,
    };

    #[derive(Debug, Default)]
    struct TrackingStore {
        inner: gang_testkit::MemoryContentStore,
        invalidated: parking_lot::Mutex<Vec<Digest>>,
    }

    impl ContentStore for TrackingStore {
        fn invalidate_existence(&self, digests: &[Digest]) {
            self.invalidated.lock().extend_from_slice(digests);
        }
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), gang_spi::PortError> {
            self.inner.find_missing(digests, missing).await
        }
        async fn read(
            &self,
            digest: Digest,
            range: gang_spi::ByteRange,
        ) -> Result<Option<gang_spi::BlobStream>, gang_spi::PortError> {
            self.inner.read(digest, range).await
        }
        async fn write(
            &self,
            digest: Digest,
            body: gang_spi::BlobStream,
        ) -> Result<(), gang_spi::PortError> {
            self.inner.write(digest, body).await
        }
        fn usage(&self) -> Option<gang_spi::EngineStore> {
            self.inner.usage()
        }
    }

    #[tokio::test]
    async fn missing_blob_completion_invalidates_and_finishes_without_retry() -> TestResult {
        let content = Arc::new(TrackingStore::default());
        let store = Arc::clone(&content);
        let runtime = ControllerRuntime {
            invalidate_existence: Some(Arc::new(move |digests| {
                store.invalidate_existence(digests);
            })),
            ..crate::actor::test_runtime()
        };
        let (controller, actor_task) = spawn_controller(
            make_scheduler(test_policy()),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            runtime,
        );
        let (addr, server_task) =
            spawn_worker_server(WorkerGrpcService::with_defaults(controller.clone())).await?;
        let mut worker = LiveSessionClient::spawn(addr, session_config("inst-missing"));
        let SessionEvent::Registered { outbound, .. } = recv_event(&mut worker.events).await?
        else {
            return Err("expected registration".into());
        };
        let mut watch = controller
            .execute(exec_spec("operations/missing", b"missing-action", None))
            .await?;
        let SessionEvent::Assign(assign) = recv_event(&mut worker.events).await? else {
            return Err("expected assignment".into());
        };
        outbound.accept(&assign.attempt).await?;
        let digest = Digest::from_bytes(b"missing blob");
        outbound
            .completed(proto::Completed {
                input_fetch: None,
                attempt: assign.attempt,
                outcome: Some(CompletedOutcome::Status(
                    gang_reapi::missing_blobs_rpc_status(&[digest], "missing"),
                )),
            })
            .await?;
        let terminal = wait_terminal(&mut watch).await?;
        assert!(
            matches!(terminal.update, OperationUpdate::Failed(gang_scheduler::TerminalFailure::MissingBlobs { digests, .. }) if digests == vec![digest])
        );
        assert_eq!(*content.invalidated.lock(), vec![digest]);
        assert!(
            worker.events.try_recv().is_err(),
            "missing blobs must not be retried"
        );
        worker.stop_and_join().await?;
        controller.shutdown().await?;
        actor_task.await?;
        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn invalid_completions_do_not_invalidate_existence() -> TestResult {
        let content = Arc::new(TrackingStore::default());
        let store = Arc::clone(&content);
        let runtime = ControllerRuntime {
            invalidate_existence: Some(Arc::new(move |digests| {
                store.invalidate_existence(digests);
            })),
            ..crate::actor::test_runtime()
        };
        let (controller, task) = spawn_controller(
            make_scheduler(test_policy()),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            runtime,
        );
        let mut owner = controller
            .register_worker(parse_register_frame(sample_register("owner"), None)?)
            .await?;
        let mut watch = controller
            .execute(exec_spec("operations/ownership", b"owner", None))
            .await?;
        let Some(WorkerOutbound::Assign(assign)) =
            tokio::time::timeout(Duration::from_secs(5), owner.outbound.recv()).await?
        else {
            return Err("expected assignment".into());
        };
        let attempt: AttemptId = assign.attempt.parse()?;
        let foreign = controller
            .register_worker(parse_register_frame(sample_register("foreign"), None)?)
            .await?;
        let bad = Digest::from_bytes(b"untrusted");
        let good = Digest::from_bytes(b"legitimate");
        let completed = |attempt_id, digest| {
            WorkerEvent::Completed(WorkerCompleted {
                attempt_id,
                status: decode_worker_status(gang_reapi::missing_blobs_rpc_status(
                    &[digest],
                    "missing",
                )),
                execution_timestamps: None,
            })
        };
        controller
            .worker_event(
                owner.key,
                completed(AttemptId::from_random_bytes([91; 16]), bad),
            )
            .await?;
        controller
            .worker_event(foreign.key, completed(attempt.clone(), bad))
            .await?;
        controller
            .worker_event(
                owner.key,
                WorkerEvent::Accept {
                    attempt_id: attempt.clone(),
                },
            )
            .await?;
        controller
            .worker_event(owner.key, completed(attempt.clone(), good))
            .await?;
        let _ = wait_terminal(&mut watch).await?;
        controller
            .worker_event(owner.key, completed(attempt, bad))
            .await?;
        let _barrier = controller
            .register_worker(parse_register_frame(sample_register("barrier"), None)?)
            .await?;
        assert_eq!(*content.invalidated.lock(), vec![good]);
        controller.shutdown().await?;
        task.await?;
        Ok(())
    }

    fn missing_input_action(content: &TrackingStore, kind: u8) -> TestResult<(Digest, Digest)> {
        use gang_reapi::build::bazel::remote::execution::v2 as reapi;
        use prost::Message as _;
        let missing_file = Digest::from_bytes(format!("absent-{kind}").as_bytes());
        let child = reapi::Directory {
            files: vec![reapi::FileNode {
                name: "file".to_owned(),
                digest: Some(gang_reapi::to_proto(&missing_file)?),
                ..Default::default()
            }],
            ..Default::default()
        };
        let child_digest = content.inner.insert(RawBytes::from(child.encode_to_vec()));
        let root = match kind {
            0 => {
                let _ = content.inner.remove(child_digest);
                child_digest
            }
            1 => content.inner.insert(RawBytes::from(
                reapi::Directory {
                    directories: vec![reapi::DirectoryNode {
                        name: "sub".to_owned(),
                        digest: Some(gang_reapi::to_proto(&child_digest)?),
                    }],
                    ..Default::default()
                }
                .encode_to_vec(),
            )),
            _ => child_digest,
        };
        let command = reapi::Command {
            arguments: vec!["true".to_owned()],
            ..Default::default()
        };
        let command_digest = content
            .inner
            .insert(RawBytes::from(command.encode_to_vec()));
        let action = reapi::Action {
            command_digest: Some(gang_reapi::to_proto(&command_digest)?),
            input_root_digest: Some(gang_reapi::to_proto(&root)?),
            platform: Some(reapi::Platform {
                properties: vec![reapi::platform::Property {
                    name: gang_types::property::ACTION_ENVIRONMENT.to_owned(),
                    value: "host:test".to_owned(),
                }],
            }),
            ..Default::default()
        };
        let action_digest = content.inner.insert(RawBytes::from(action.encode_to_vec()));
        let missing = if kind == 0 {
            child_digest
        } else {
            missing_file
        };
        Ok((action_digest, missing))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn execute_returns_missing_precondition_from_real_worker() -> TestResult {
        use futures::StreamExt as _;
        use gang_reapi::build::bazel::remote::execution::v2 as reapi;
        use gang_reapi::build::bazel::remote::execution::v2::execution_server::Execution as _;
        use gang_reapi::google::longrunning::operation;
        use gang_types::WorkerLifetime;
        use prost::Message as _;

        let content = Arc::new(TrackingStore::default());
        let store = Arc::clone(&content);
        let runtime = ControllerRuntime {
            invalidate_existence: Some(Arc::new(move |digests| {
                store.invalidate_existence(digests);
            })),
            ..crate::actor::test_runtime()
        };
        let (controller, actor_task) = spawn_controller(
            make_scheduler(test_policy()),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            runtime,
        );
        let actions = Arc::new(gang_testkit::MemoryActionStore::new());
        let (addr, server) =
            spawn_worker_server(WorkerGrpcService::with_defaults(controller.clone())).await?;
        let execution = crate::reapi_execution::ExecutionService::with_defaults(
            controller.clone(),
            Arc::clone(&actions),
            crate::Inliner::new(
                Arc::clone(&content),
                crate::InflightBlobBudget::new(gang_types::NonZeroBytes::mib(16)),
                4 * 1024 * 1024,
                Arc::new(SystemClock::new()),
                &opentelemetry::global::meter("gang.action_cache"),
            ),
        );
        for kind in 0..3 {
            let tmp = tempfile::TempDir::new()?;
            let mut spec =
                crate::worker::tests::test_spec(tmp.path(), WorkerLifetime::LongLived, kind == 1)?;
            spec.properties = fleet_props("small", 8);
            spec.instance = InstanceId::try_new(format!("inst-integrated-{kind}"))?;
            spec.worker.tree_cache_min_files = NonZeroUsize::MIN;
            let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
            let worker = crate::worker::tests::spawn_direct_worker(
                spec,
                Arc::clone(&content),
                Arc::clone(&actions),
                addr,
                stop_rx,
            );
            let _ = wait_for_snapshot(&controller, |snapshot| !snapshot.workers.is_empty()).await?;
            let (action_digest, missing) = missing_input_action(&content, kind)?;
            let mut stream = execution
                .execute(tonic::Request::new(reapi::ExecuteRequest {
                    action_digest: Some(gang_reapi::to_proto(&action_digest)?),
                    ..Default::default()
                }))
                .await?
                .into_inner();
            let terminal = tokio::time::timeout(Duration::from_secs(10), async {
                while let Some(operation) = stream.next().await {
                    let operation = operation?;
                    if operation.done {
                        return Ok::<_, tonic::Status>(Some(operation));
                    }
                }
                Ok(None)
            })
            .await??
            .ok_or("missing terminal operation")?;
            let Some(operation::Result::Response(response)) = terminal.result else {
                return Err("missing execute response".into());
            };
            let response = reapi::ExecuteResponse::decode(response.value.as_slice())?;
            let status = response.status.ok_or("missing status")?;
            assert_eq!(gang_reapi::extract_missing_blobs(&status), vec![missing]);
            assert_eq!(
                status.code,
                gang_reapi::google::rpc::Code::FailedPrecondition as i32
            );
            assert!(content.invalidated.lock().contains(&missing));
            let _ = stop_tx.send(());
            worker.await??;
            let _ = wait_for_snapshot(&controller, |snapshot| snapshot.workers.is_empty()).await?;
        }
        controller.shutdown().await?;
        actor_task.await?;
        server.abort();
        Ok(())
    }

    #[test]
    fn empty_digest_does_not_classify_as_missing_blob() {
        use prost::Message as _;
        let failure = gang_reapi::google::rpc::PreconditionFailure {
            violations: vec![gang_reapi::google::rpc::precondition_failure::Violation {
                r#type: "MISSING".to_owned(),
                subject: format!("blobs/{}/0", Digest::EMPTY.hex()),
                description: String::new(),
            }],
        };
        let mut status = gang_reapi::missing_blobs_rpc_status(&[], "missing");
        status.details[0].value = failure.encode_to_vec();
        let frame = proto::Completed {
            input_fetch: None,
            attempt: AttemptId::from_random_bytes([33; 16]).to_string(),
            outcome: Some(CompletedOutcome::Status(status)),
        };
        let (completed, _) = parse_completed_frame(frame, &mut HashMap::new()).expect("frame");
        assert!(matches!(completed.status, CompletionStatus::Failed(_)));
    }

    #[test]
    fn worker_completion_frame_preserves_unavailable_and_opaque_details() {
        let frame = proto::Completed {
            input_fetch: None,
            attempt: AttemptId::from_random_bytes([34; 16]).to_string(),
            outcome: Some(CompletedOutcome::Status(RpcStatus {
                code: RpcCode::Unavailable as i32,
                message: "upstream unavailable".to_owned(),
                details: vec![prost_types::Any {
                    type_url: "type.googleapis.com/example.WorkerDetail".to_owned(),
                    value: vec![0x0a, 0x00],
                }],
            })),
        };
        let (completed, _) = parse_completed_frame(frame, &mut HashMap::new()).expect("frame");
        assert_eq!(
            completed.status,
            CompletionStatus::Failed(WorkerFailure {
                code: WorkerFailureCode::Retryable(RpcCode::Unavailable as i32),
                message: "upstream unavailable".to_owned(),
                details: vec![WorkerFailureDetail {
                    type_url: "type.googleapis.com/example.WorkerDetail".to_owned(),
                    value: vec![0x0a, 0x00],
                }],
            })
        );
    }

    #[test]
    fn only_recognized_disk_error_info_triggers_disk_shortage() {
        let disk = CapacityFailure::DiskShortage.status();
        let mut malformed = disk.clone();
        malformed.details[0].value = vec![0xff];
        let mut foreign = disk.clone();
        foreign.details[0].value = ErrorInfo {
            domain: "other.worker".to_owned(),
            reason: "DISK_SHORTAGE".to_owned(),
            ..ErrorInfo::default()
        }
        .encode_to_vec();
        let mut untyped = disk.clone();
        untyped.details.clear();

        for status in [
            malformed,
            foreign,
            untyped,
            CapacityFailure::VfsLeaseBudget.status(),
        ] {
            let CompletionStatus::Failed(failure) = decode_worker_status(status) else {
                panic!("capacity failure must not succeed");
            };
            assert_eq!(
                failure.code,
                WorkerFailureCode::Retryable(RpcCode::ResourceExhausted as i32)
            );
        }
        let CompletionStatus::Failed(failure) = decode_worker_status(disk) else {
            panic!("local disk shortage must not succeed");
        };
        assert_eq!(failure.code, WorkerFailureCode::DiskShortage);
    }

    #[test]
    fn malformed_status_fails_only_the_attempt_and_gets_a_diagnostic() {
        for code in [RpcCode::Ok as i32, i32::MAX] {
            let frame = proto::Completed {
                input_fetch: None,
                attempt: AttemptId::from_random_bytes([35; 16]).to_string(),
                outcome: Some(CompletedOutcome::Status(RpcStatus {
                    code,
                    ..RpcStatus::default()
                })),
            };
            let (completed, _) =
                parse_completed_frame(frame, &mut HashMap::new()).expect("attempt-local status");
            let CompletionStatus::Failed(failure) = completed.status else {
                panic!("malformed status must not succeed");
            };
            assert_eq!(
                failure.code,
                WorkerFailureCode::Retryable(RpcCode::Unknown as i32)
            );
            assert!(!failure.message.is_empty());
        }
    }

    #[test]
    fn the_working_set_reaches_the_scheduler_executed_report() {
        // The pressure retry: a working set sampled below the scope's high-water mark.
        let working_set = 160_172 * 1024;
        let mut usage = crate::worker_sampling::AttemptUsage::default();
        usage.record_working_set(working_set);
        usage.record_memory(197_984 * 1024);
        let id = AttemptId::from_random_bytes([25; 16]);
        let (executed, _) = parse_executed_frame(proto::Executed {
            attempt: id.as_str().to_owned(),
            usage: Some(usage.to_proto()),
            ..Default::default()
        })
        .expect("executed");
        assert_eq!(
            executed.usage.peak_memory,
            Some(Bytes::new(working_set)),
            "the scheduler learns the working set, not page cache"
        );
    }

    #[test]
    fn cpu_starved_flag_reaches_scheduler_executed_report() {
        let mut usage = crate::worker_sampling::AttemptUsage::default();
        usage.cpu_time = Some(Duration::from_secs(10));
        usage.cpu_starved = true;
        let id = AttemptId::from_random_bytes([24; 16]);
        let (executed, _) = parse_executed_frame(proto::Executed {
            attempt: id.as_str().to_owned(),
            usage: Some(usage.to_proto()),
            ..Default::default()
        })
        .expect("executed");
        assert_eq!(executed.usage.cpu_time, Some(Duration::from_secs(10)));
        assert!(executed.usage.cpu_starved);
    }

    #[test]
    fn deprecated_peak_field_is_not_read_for_learning() {
        #[allow(deprecated)]
        let usage = proto::ResourceUsage {
            peak_window_cpu_millicores: Some(15_000),
            ..Default::default()
        };
        let id = AttemptId::from_random_bytes([25; 16]);
        let (executed, _) = parse_executed_frame(proto::Executed {
            attempt: id.as_str().to_owned(),
            usage: Some(usage),
            ..Default::default()
        })
        .expect("executed");
        assert!(!executed.usage.cpu_starved);
        assert_eq!(
            executed.usage.cpu_time, None,
            "unmeasured CPU stays unmeasured"
        );
    }

    #[test]
    fn cpu_starved_encodes_on_field_nine_and_omits_field_seven() {
        use prost::Message;

        let encoded = proto::ResourceUsage {
            cpu_starved: true,
            ..Default::default()
        }
        .encode_to_vec();
        // Field 9, wire type 0 (varint) => tag (9 << 3) | 0 = 0x48, value 1 = 0x01.
        assert_eq!(encoded, vec![0x48, 0x01]);
    }

    #[test]
    fn retired_field_seven_from_previous_worker_is_ignored_on_wire() {
        use prost::Message;

        // A v0.4.11 worker writes field 1 (`cpu_time` = 13 s) and retired field 7
        // (`window_quantile_cpu_millicores` = 15,000, tag 7 varint = 0x38, value varint = 0x98 0x75).
        let base = proto::ResourceUsage {
            cpu_time: Some(prost_types::Duration {
                seconds: 13,
                nanos: 0,
            }),
            ..Default::default()
        };
        let mut wire = base.encode_to_vec();
        wire.extend_from_slice(&[7 << 3, 0x98, 0x75]);
        let decoded = proto::ResourceUsage::decode(wire.as_slice()).expect("decode v0.4.11 usage");
        let id = AttemptId::from_random_bytes([26; 16]);
        let (executed, _) = parse_executed_frame(proto::Executed {
            attempt: id.as_str().to_owned(),
            usage: Some(decoded),
            ..Default::default()
        })
        .expect("executed");
        assert_eq!(executed.usage.cpu_time, Some(Duration::from_secs(13)));
        assert!(!executed.usage.cpu_starved);
    }

    #[test]
    fn cpu_pressure_parses_present_zero_and_absent_distinctly() {
        let id = AttemptId::from_random_bytes([27; 16]);
        let parse = |cpu_pressure| {
            let (executed, _) = parse_executed_frame(proto::Executed {
                attempt: id.as_str().to_owned(),
                usage: Some(proto::ResourceUsage {
                    cpu_pressure,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .expect("executed");
            executed.usage.cpu_pressure
        };
        assert_eq!(
            parse(Some(prost_types::Duration {
                seconds: 0,
                nanos: 120_000_000,
            })),
            Some(Duration::from_millis(120))
        );
        assert_eq!(
            parse(Some(prost_types::Duration {
                seconds: 0,
                nanos: 0,
            })),
            Some(Duration::ZERO)
        );
        assert_eq!(
            parse(None),
            None,
            "absent wire cpu_pressure must decode as None, never zero"
        );
    }

    #[test]
    fn io_pressure_parses_present_zero_and_absent_distinctly() {
        let id = AttemptId::from_random_bytes([28; 16]);
        let parse = |io_pressure| {
            let (executed, _) = parse_executed_frame(proto::Executed {
                attempt: id.as_str().to_owned(),
                usage: Some(proto::ResourceUsage {
                    io_pressure,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .expect("executed");
            executed.usage
        };
        let measured = parse(Some(prost_types::Duration {
            seconds: 22,
            nanos: 0,
        }));
        assert_eq!(measured.io_pressure, Some(Duration::from_secs(22)));
        assert_eq!(measured.cpu_pressure, None);
        assert_eq!(
            parse(Some(prost_types::Duration {
                seconds: 0,
                nanos: 0,
            }))
            .io_pressure,
            Some(Duration::ZERO)
        );
        assert_eq!(
            parse(None).io_pressure,
            None,
            "an older worker's Executed has no io_pressure: None, never zero"
        );
    }

    #[test]
    fn timeout_kills_are_reported_to_the_scheduler() {
        for reason in [
            proto::KillReason::Timeout,
            proto::KillReason::DeadlineExceeded,
        ] {
            let id = AttemptId::from_random_bytes([23; 16]);
            let (executed, _) = parse_executed_frame(proto::Executed {
                attempt: id.as_str().to_owned(),
                kill: Some(proto::Kill {
                    attempt: id.as_str().to_owned(),
                    reason: reason as i32,
                }),
                ..Default::default()
            })
            .expect("executed");
            assert_eq!(executed.termination, Termination::DeadlineExceeded);
        }
    }

    #[test]
    fn executed_frames_keep_their_termination() {
        let id = AttemptId::from_random_bytes([24; 16]);
        let parse = |kill: Option<proto::KillReason>| {
            parse_executed_frame(proto::Executed {
                attempt: id.as_str().to_owned(),
                kill: kill.map(|reason| proto::Kill {
                    attempt: id.as_str().to_owned(),
                    reason: reason as i32,
                }),
                ..Default::default()
            })
            .expect("executed")
            .0
            .termination
        };
        assert_eq!(parse(None), Termination::Exited);
        assert_eq!(
            parse(Some(proto::KillReason::Cancelled)),
            Termination::Cancelled,
            "a worker stop truncates the attempt; it is not a natural exit"
        );
        assert_eq!(
            parse(Some(proto::KillReason::Memory)),
            Termination::Killed(KillCause::MemoryPressure)
        );
        assert_eq!(
            parse(Some(proto::KillReason::DiskLimit)),
            Termination::Killed(KillCause::SoftDisk)
        );
    }

    fn fleet_props(name: &str, mem_gib: u64) -> FleetProperties {
        FleetProperties::new(
            &FleetName::try_new(name).expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("env"),
            Resources {
                vcpus: 8,
                memory: Bytes::gib(mem_gib),
                disk: Bytes::gib(100),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        )
    }

    fn single_fleet_catalog() -> FleetCatalog {
        FleetCatalog::try_new(vec![fleet_props("small", 8)]).expect("catalog")
    }

    fn test_policy() -> SchedulerPolicy {
        let mut actions = ActionsConfig::default();
        actions.cold_start.cpu_millicores = NonZeroU32::new(2_000).expect("2000");
        actions.cold_start.memory = WholeKib::from_units(2 * 1024 * 1024);
        actions.cold_start.disk = WholeKib::from_units(4 * 1024 * 1024);
        SchedulerPolicy {
            actions,
            expected_gang_version: "0.3.9".to_owned(),
            dispatch_ack_timeout: Duration::from_secs(5),
            worker_timeout: Duration::from_secs(10),
            client_action_timeout: Duration::from_secs(15),
            attempt_budget: Duration::from_secs(30),
            ..SchedulerPolicy::default()
        }
    }

    fn make_scheduler(policy: SchedulerPolicy) -> Scheduler {
        let catalog = single_fleet_catalog();
        let learned =
            Learned::new(&policy.actions, &policy.scaling, catalog.len()).expect("learned");
        Scheduler::new(policy, &catalog, learned).expect("scheduler")
    }

    fn sample_register(instance: &str) -> proto::Register {
        proto::Register {
            instance: instance.to_owned(),
            fleet: "small".to_owned(),
            gang_version: "0.3.9".to_owned(),
            properties: HashMap::from([(property::ISA.to_owned(), "x86-64".to_owned())]),
            capacity: Some(proto::Resources {
                cpu_millicores: 16_000,
                memory_bytes: 8 << 30,
                disk_bytes: 100 << 30,
            }),
            ceilings: Some(proto::Resources {
                cpu_millicores: 8_000,
                memory_bytes: 8 << 30,
                disk_bytes: 100 << 30,
            }),
            max_inflight: 4,
            single_use: false,
            retirement: false,
            admission: None,
            environment: Some(proto::ActionEnvironment {
                identity: "host:test".to_owned(),
            }),
            instance_type: "m8id.4xlarge".to_owned(),
        }
    }

    #[test]
    fn register_frame_passes_its_instance_type_through() -> TestResult {
        let typed = parse_register_frame(sample_register("typed"), None)?;
        assert_eq!(
            typed.instance_type.as_deref().map(InstanceType::as_str),
            Some("m8id.4xlarge")
        );
        let mut untyped = sample_register("untyped");
        untyped.instance_type.clear();
        assert_eq!(parse_register_frame(untyped, None)?.instance_type, None);
        let mut invalid = sample_register("invalid");
        invalid.instance_type = "m8id 4xlarge".to_owned();
        assert_eq!(
            parse_register_frame(invalid, None).unwrap_err().code(),
            Code::InvalidArgument
        );
        Ok(())
    }

    fn exec_spec(name: &str, seed: &[u8], origin: Option<Origin>) -> ExecuteSpec {
        let request = AdmissionRequest {
            name: crate::actor::test_operation_name(name),
            action_digest: Digest::from_bytes(seed),
            command_digest: format!("cmd-{name}"),
            platform_properties: [
                (property::ISA.to_owned(), "x86-64".to_owned()),
                (
                    property::ACTION_ENVIRONMENT.to_owned(),
                    "host:test".to_owned(),
                ),
            ]
            .into_iter()
            .collect(),
            skip_cache_lookup: false,
            do_not_cache: false,
            source: SourceId::from_identity_str("github-actions:alice"),
            build: Some("12rsfjsg79g6h7f3".parse::<BuildId>().expect("build")),
            target: Some(TargetLabel::try_new("//app:bin").expect("target")),
            mnemonic: Some(Mnemonic::try_new("Rustc").expect("mnemonic")),
            priority: 100,
            initial_watchers: 1,
        };
        ExecuteSpec {
            request,
            caller: None,
            origin,
            inline: Some(InlineActionPayload {
                action: RawBytes::from_static(b"inline-action"),
                command: RawBytes::from_static(b"inline-command"),
            }),
            timeout: Some(Duration::from_secs(20)),
        }
    }

    fn test_origin() -> Origin {
        let identity = Arc::new(Identity::new(
            ProviderName::try_new("github-actions").expect("provider"),
            Principal::try_new("alice").expect("principal"),
        ));
        Origin {
            build: BuildKey {
                principal: identity,
                invocation: InvocationId::try_new("inv-1").expect("inv"),
            },
            correlated: None,
            tool: None,
            target: Some(TargetLabel::try_new("//app:bin").expect("target")),
            mnemonic: Some(Mnemonic::try_new("Rustc").expect("mnemonic")),
        }
    }

    fn session_config(instance: &str) -> SessionConfig {
        SessionConfig::new(
            sample_register(instance),
            NonZeroDuration::from_secs(5),
            NonZeroBytes::mib(4),
        )
    }

    fn endpoint_connector(addr: SocketAddr) -> impl SessionConnector {
        let uri = format!("http://{addr}");
        move || {
            let uri = uri.clone();
            async move {
                let endpoint = Endpoint::from_shared(uri)
                    .map_err(|err| ConnectError::Transient(Box::new(err)))?;
                let channel = endpoint
                    .connect()
                    .await
                    .map_err(|err| ConnectError::from_transport(Box::new(err)))?;
                Ok(ConnectedChannel {
                    channel,
                    revoked: None,
                    relay: None,
                })
            }
        }
    }

    async fn spawn_worker_server(
        service: WorkerGrpcService,
    ) -> TestResult<(SocketAddr, JoinHandle<()>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let incoming = stream::unfold(listener, |listener| async move {
            let (stream, _) = listener.accept().await.ok()?;
            Some((Ok::<_, std::io::Error>(stream), listener))
        });
        let handle = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming(incoming)
                .await;
        });
        Ok((addr, handle))
    }

    async fn wait_for_snapshot(
        controller: &ControllerHandle,
        predicate: impl Fn(&SchedulerSnapshot) -> bool,
    ) -> TestResult<SchedulerSnapshot> {
        let mut snap = SchedulerSnapshot::default();
        for _ in 0..100 {
            controller.snapshot(&mut snap).await?;
            if predicate(&snap) {
                return Ok(snap);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Err(format!("timed out waiting for snapshot condition: {snap:?}").into())
    }

    async fn recv_event(rx: &mut mpsc::Receiver<SessionEvent>) -> TestResult<SessionEvent> {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .map_err(|_| "timed out waiting for SessionEvent")?
            .ok_or_else(|| "SessionEvent channel closed unexpectedly".into())
    }

    struct LiveSessionClient {
        events: mpsc::Receiver<SessionEvent>,
        stop: Arc<Notify>,
        task: JoinHandle<Result<(), crate::worker_session::SessionError>>,
    }

    impl LiveSessionClient {
        fn spawn(addr: SocketAddr, cfg: SessionConfig) -> Self {
            let (events_tx, events) = mpsc::channel(32);
            let stop = Arc::new(Notify::new());
            let stop_wait = Arc::clone(&stop);
            let task = tokio::spawn(async move {
                let mut connector = endpoint_connector(addr);
                run_session(
                    &cfg,
                    &mut connector,
                    &|| (WorkerCacheStats::default(), Some(8 << 30)),
                    &SystemClock::new(),
                    events_tx,
                    stop_wait.notified(),
                )
                .await
            });
            Self { events, stop, task }
        }

        async fn stop_and_join(self) -> TestResult {
            self.stop.notify_one();
            self.task.await??;
            Ok(())
        }
    }

    struct RawWorkerConn {
        tx: mpsc::Sender<proto::WorkerMessage>,
        inbound: tonic::Streaming<proto::ControllerMessage>,
        worker_id: String,
    }

    async fn connect_raw_worker(addr: SocketAddr, instance: &str) -> TestResult<RawWorkerConn> {
        let channel = Endpoint::from_shared(format!("http://{addr}"))?
            .connect()
            .await?;
        let mut client = WorkerServiceClient::new(channel);
        let (tx, rx) = mpsc::channel::<proto::WorkerMessage>(16);
        tx.send(proto::WorkerMessage {
            effective_max_inflight: None,
            kind: Some(WorkerKind::Register(sample_register(instance))),
        })
        .await?;
        let outbound_stream =
            stream::unfold(
                rx,
                |mut rx| async move { rx.recv().await.map(|msg| (msg, rx)) },
            );
        let mut inbound = client.connect(outbound_stream).await?.into_inner();
        let Some(proto::ControllerMessage {
            kind: Some(ControllerKind::Registered(reg)),
        }) = inbound.message().await?
        else {
            return Err("expected Registered frame".into());
        };
        Ok(RawWorkerConn {
            tx,
            inbound,
            worker_id: reg.worker_id,
        })
    }

    fn sample_executed(attempt: String) -> proto::Executed {
        proto::Executed {
            attempt,
            usage: Some(proto::ResourceUsage {
                cpu_time: Some(prost_types::Duration {
                    seconds: 1,
                    nanos: 250_000_000,
                }),
                peak_memory_bytes: Some(256 << 20),
                peak_disk_bytes: Some(128 << 20),
                oom_kills: 0,
                sampled: true,
                ..Default::default()
            }),
            kill: None,
            status: None,
            exit_code: 0,
            started: Some(prost_types::Timestamp {
                seconds: 1_700_000_001,
                nanos: 0,
            }),
            finished: Some(prost_types::Timestamp {
                seconds: 1_700_000_003,
                nanos: 500_000_000,
            }),
        }
    }

    async fn wait_terminal(
        watch: &mut crate::actor::OperationWatch,
    ) -> TestResult<crate::actor::OperationWatchState> {
        let mut state = watch.current();
        while !state.is_terminal() {
            state = tokio::time::timeout(Duration::from_secs(5), watch.changed()).await??;
        }
        Ok(state)
    }

    async fn complete_attempt_and_check_result(
        outbound: &SessionOutbound,
        attempt: String,
        watch: &mut crate::actor::OperationWatch,
    ) -> TestResult {
        outbound.accept(&attempt).await?;
        let state = tokio::time::timeout(Duration::from_secs(5), watch.changed()).await??;
        assert!(matches!(state.update, OperationUpdate::Executing { .. }));

        outbound.executed(sample_executed(attempt.clone())).await?;
        let expected_result = ActionResult {
            exit_code: 0,
            stdout_raw: RawBytes::from_static(b"hello from worker"),
            stderr_raw: RawBytes::new(),
            ..Default::default()
        };
        outbound
            .completed(proto::Completed {
                input_fetch: Some(proto::InputFetchStats {
                    elapsed_millis: 10,
                    local_blobs: 2,
                    local_bytes: 100,
                    remote_blobs: 1,
                    remote_bytes: 50,
                    relayed_blobs: 3,
                    relayed_bytes: 700,
                    tree_levels: 4,
                    tree_wait_micros: 9_000,
                    dir_cache_hits: 0,
                    dir_disk_hits: 0,
                    dir_relayed: 0,
                    dir_s3: 0,
                    remote_source: proto::InputFetchSource::Direct.into(),
                }),
                attempt,
                outcome: Some(CompletedOutcome::Result(expected_result.clone())),
            })
            .await?;

        let terminal = wait_terminal(watch).await?;
        assert_eq!(terminal.update, OperationUpdate::Completed);
        assert_eq!(terminal.result, Some(expected_result));
        Ok(())
    }

    async fn assert_execution_observed(
        observations: &mut Observations,
        worker_id: WorkerId,
    ) -> TestResult {
        let mut next = async || {
            tokio::time::timeout(Duration::from_secs(5), observations.next())
                .await
                .map(|delivery| delivery.and_then(gang_spi::Delivery::into_observation))
        };
        let Some(Observation::Queued(wait)) = next().await? else {
            return Err("expected the queue wait before the execution".into());
        };
        assert_eq!(wait.end, gang_spi::QueueEnd::Dispatched);
        let obs = next().await?.ok_or("expected Observation::Executed")?;
        let Observation::Executed(executed_obs) = obs else {
            return Err("expected Observation::Executed variant".into());
        };
        assert_eq!(executed_obs.exit_code, 0);
        assert!(!executed_obs.error);
        assert_eq!(executed_obs.worker, Some(worker_id));
        assert_eq!(
            executed_obs.times.executing.map(|p| p.duration()),
            Some(Duration::from_millis(2_500))
        );
        Ok(())
    }

    async fn assert_attempt_attribution(
        controller: &ControllerHandle,
        name: &gang_types::OperationName,
    ) -> TestResult {
        let mut operation = controller
            .operation_attribution(name.id().expect("operation id"))
            .await?
            .ok_or("operation retained")?;
        assert_eq!(operation.attempts.len(), 1);
        let attempt = operation.attempts.pop_front().expect("finished attempt");
        assert_eq!(attempt.outcome, gang_spi::AttemptOutcome::ExitCode(0));
        assert_eq!(
            attempt.times.executing.map(|phase| phase.duration()),
            Some(Duration::from_millis(2_500))
        );
        assert_eq!(
            attempt.input_fetch,
            Some(InputHydration {
                elapsed_millis: 10,
                local_blobs: 2,
                local_bytes: 100,
                remote_blobs: 1,
                remote_bytes: 50,
                relayed_blobs: 3,
                relayed_bytes: 700,
                source: InputSource::Direct,
            })
        );
        Ok(())
    }

    #[tokio::test]
    async fn older_native_worker_completes_execution_over_grpc() -> TestResult {
        let (obs_sink, mut obs_rx) = ObservationSink::channel(
            NonZeroUsize::new(16).expect("16"),
            NonZeroUsize::new(16).expect("16"),
        );
        let runtime = ControllerRuntime {
            observations: Some(obs_sink),
            ..crate::actor::test_runtime()
        };
        let (controller, actor_task) = spawn_controller(
            make_scheduler(SchedulerPolicy {
                expected_gang_version: "0.4.7".to_owned(),
                ..test_policy()
            }),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            runtime,
        );

        let svc_config = WorkerServiceConfig {
            keepalive_interval: NonZeroDuration::from_secs(3),
            registration_timeout: NonZeroDuration::from_secs(5),
            small_blob_max_bytes: 0,
            tree_resolve_max_bytes: 0,
        };
        let (addr, server_task) =
            spawn_worker_server(WorkerGrpcService::new(controller.clone(), svc_config)).await?;
        let mut cfg = session_config("inst-e2e");
        cfg.register.gang_version = "0.4.6".to_owned();
        let mut worker = LiveSessionClient::spawn(addr, cfg);

        let SessionEvent::Registered {
            worker_id,
            keepalive_interval,
            outbound,
            ..
        } = recv_event(&mut worker.events).await?
        else {
            return Err("expected SessionEvent::Registered".into());
        };
        assert!(worker_id.as_str().starts_with("inst-e2e-"));
        assert_eq!(keepalive_interval, Duration::from_secs(3));

        // Submit an execution operation and verify Assign arrives at the real worker session.
        let mut watch = controller
            .execute(exec_spec(
                "operations/e2e-1",
                b"action-e2e-1",
                Some(test_origin()),
            ))
            .await?;

        let SessionEvent::Assign(assign) = recv_event(&mut worker.events).await? else {
            return Err("expected SessionEvent::Assign".into());
        };
        assert_eq!(assign.operation, watch.name().as_str());
        assert_eq!(assign.action.as_deref(), Some(&b"inline-action"[..]));
        assert_eq!(assign.command.as_deref(), Some(&b"inline-command"[..]));
        assert_eq!(assign.target, "//app:bin");
        assert_eq!(assign.mnemonic, "Rustc");

        complete_attempt_and_check_result(&outbound, assign.attempt, &mut watch).await?;
        assert_attempt_attribution(&controller, watch.name()).await?;
        assert_execution_observed(&mut obs_rx, worker_id).await?;

        // Stop worker cleanly (sends GoingAway + closes stream) -> controller removes worker.
        worker.stop_and_join().await?;
        let snap = wait_for_snapshot(&controller, |s| s.workers.is_empty()).await?;
        assert!(snap.workers.is_empty());

        controller.shutdown().await?;
        actor_task.await?;
        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn registration_hands_the_controllers_small_blob_limit_to_the_worker() -> TestResult {
        let (controller, actor_task) = spawn_controller(
            make_scheduler(test_policy()),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );
        let config = WorkerServiceConfig::default()
            .with_small_blob_max_bytes(4096)
            .with_tree_resolve_max_bytes(1024 * 1024);
        let (addr, server_task) =
            spawn_worker_server(WorkerGrpcService::new(controller.clone(), config)).await?;
        let mut worker = LiveSessionClient::spawn(addr, session_config("inst-small"));

        let SessionEvent::Registered {
            small_blob_max_bytes,
            tree_resolve_max_bytes,
            ..
        } = recv_event(&mut worker.events).await?
        else {
            return Err("expected SessionEvent::Registered".into());
        };

        assert_eq!(small_blob_max_bytes, 4096);
        assert_eq!(tree_resolve_max_bytes, 1024 * 1024);
        worker.stop_and_join().await?;
        controller.shutdown().await?;
        actor_task.await?;
        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn decline_disk_shortage_and_kill_roundtrip() -> TestResult {
        let (controller, actor_task) = spawn_controller(
            make_scheduler(test_policy()),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );
        let (addr, server_task) =
            spawn_worker_server(WorkerGrpcService::with_defaults(controller.clone())).await?;

        // Start Worker 1.
        let (ev1_tx, mut ev1_rx) = mpsc::channel(32);
        let stop1 = Arc::new(Notify::new());
        let stop1_wait = Arc::clone(&stop1);
        let cfg1 = session_config("inst-decline-1");
        let w1_task = tokio::spawn(async move {
            let mut connector = endpoint_connector(addr);
            run_session(
                &cfg1,
                &mut connector,
                &|| (WorkerCacheStats::default(), None),
                &SystemClock::new(),
                ev1_tx,
                stop1_wait.notified(),
            )
            .await
        });
        let SessionEvent::Registered { outbound: out1, .. } = recv_event(&mut ev1_rx).await? else {
            return Err("expected worker 1 Registered".into());
        };

        // Submit op 1 -> assigned to Worker 1 -> Worker 1 declines with DiskShortage.
        let mut watch1 = controller
            .execute(exec_spec("operations/decline-op", b"decline-op", None))
            .await?;
        let SessionEvent::Assign(assign1) = recv_event(&mut ev1_rx).await? else {
            return Err("expected Assign on worker 1".into());
        };
        out1.decline(&assign1.attempt, proto::DeclineReason::DiskShortage, 4096)
            .await?;

        // Op 1 must be requeued while Worker 1 holds disk_hold.
        let snap = wait_for_snapshot(&controller, |s| s.queued.len() == 1).await?;
        assert_eq!(snap.queued.len(), 1);
        assert_eq!(snap.executing.len(), 0);

        // Start Worker 2 -> immediately picks up the requeued op 1.
        let (ev2_tx, mut ev2_rx) = mpsc::channel(32);
        let stop2 = Arc::new(Notify::new());
        let stop2_wait = Arc::clone(&stop2);
        let cfg2 = session_config("inst-decline-2");
        let w2_task = tokio::spawn(async move {
            let mut connector = endpoint_connector(addr);
            run_session(
                &cfg2,
                &mut connector,
                &|| (WorkerCacheStats::default(), None),
                &SystemClock::new(),
                ev2_tx,
                stop2_wait.notified(),
            )
            .await
        });
        let SessionEvent::Registered { outbound: out2, .. } = recv_event(&mut ev2_rx).await? else {
            return Err("expected worker 2 Registered".into());
        };

        let SessionEvent::Assign(assign2) = recv_event(&mut ev2_rx).await? else {
            return Err("expected requeued Assign on worker 2".into());
        };
        assert_eq!(
            assign2.operation,
            crate::actor::test_operation_name("operations/decline-op").as_str()
        );
        out2.accept(&assign2.attempt).await?;
        let _ = tokio::time::timeout(Duration::from_secs(5), watch1.changed()).await??;

        // Cancel op 1 while running on Worker 2 -> Worker 2 must receive Kill(Cancelled)!
        controller.cancel(watch1.key()).await?;
        let SessionEvent::Kill { attempt, reason } = recv_event(&mut ev2_rx).await? else {
            return Err("expected Kill on worker 2".into());
        };
        assert_eq!(attempt, assign2.attempt);
        assert_eq!(reason, proto::KillReason::Cancelled);

        stop1.notify_one();
        stop2.notify_one();
        w1_task.await??;
        w2_task.await??;
        controller.shutdown().await?;
        actor_task.await?;
        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn set_draining_on_initial_cordon_and_live_mid_session_cordon() -> TestResult {
        let (controller, actor_task) = spawn_controller(
            make_scheduler(test_policy()),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );
        let (addr, server_task) =
            spawn_worker_server(WorkerGrpcService::with_defaults(controller.clone())).await?;

        let fleet = FleetName::try_new("small")?;
        let instance = InstanceId::try_new("inst-cordon")?;

        // Pre-cordon the physical instance BEFORE the worker connects.
        controller.set_draining(&fleet, &instance, true).await?;

        let (events_tx, mut events_rx) = mpsc::channel(32);
        let stop = Arc::new(Notify::new());
        let stop_wait = Arc::clone(&stop);
        let cfg = session_config("inst-cordon");
        let client_task = tokio::spawn(async move {
            let mut connector = endpoint_connector(addr);
            run_session(
                &cfg,
                &mut connector,
                &|| (WorkerCacheStats::default(), None),
                &SystemClock::new(),
                events_tx,
                stop_wait.notified(),
            )
            .await
        });

        // Frame 1: Registered.
        assert!(matches!(
            recv_event(&mut events_rx).await?,
            SessionEvent::Registered { .. }
        ));
        // Frame 2: immediate SetDraining(true) because instance was pre-cordoned!
        assert!(matches!(
            recv_event(&mut events_rx).await?,
            SessionEvent::SetDraining(true)
        ));

        // Live mid-session uncordon -> SetDraining(false).
        controller.set_draining(&fleet, &instance, false).await?;
        assert!(matches!(
            recv_event(&mut events_rx).await?,
            SessionEvent::SetDraining(false)
        ));

        // Live mid-session cordon -> SetDraining(true).
        controller.set_draining(&fleet, &instance, true).await?;
        assert!(matches!(
            recv_event(&mut events_rx).await?,
            SessionEvent::SetDraining(true)
        ));

        stop.notify_one();
        client_task.await??;
        controller.shutdown().await?;
        actor_task.await?;
        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn rehome_during_controller_hand_off_drains_and_closes_session() -> TestResult {
        let (controller, actor_task) = spawn_controller(
            make_scheduler(test_policy()),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );
        let (addr, server_task) =
            spawn_worker_server(WorkerGrpcService::with_defaults(controller.clone())).await?;

        let (events_tx, mut events_rx) = mpsc::channel(32);
        let stop = Arc::new(Notify::new());
        let stop_wait = Arc::clone(&stop);
        let cfg = session_config("inst-rehome");
        let client_task = tokio::spawn(async move {
            let mut connector = endpoint_connector(addr);
            run_session(
                &cfg,
                &mut connector,
                &|| (WorkerCacheStats::default(), None),
                &SystemClock::new(),
                events_tx,
                stop_wait.notified(),
            )
            .await
        });

        let SessionEvent::Registered { outbound, .. } = recv_event(&mut events_rx).await? else {
            return Err("expected Registered".into());
        };

        // Start an active attempt so hand_off drains first and waits to Rehome until completion.
        let mut watch = controller
            .execute(exec_spec("operations/rehome-op", b"rehome-op", None))
            .await?;
        let SessionEvent::Assign(assign) = recv_event(&mut events_rx).await? else {
            return Err("expected Assign".into());
        };
        outbound.accept(&assign.attempt).await?;
        let _ = tokio::time::timeout(Duration::from_secs(5), watch.changed()).await??;

        let mut drain = ControllerDrain::default();
        controller.hand_off(true, &mut drain).await?;
        assert!(
            !drain.complete,
            "active attempt must delay drain completion"
        );

        assert!(matches!(
            recv_event(&mut events_rx).await?,
            SessionEvent::SetDraining(true)
        ));

        // Finish the active attempt -> controller immediately emits Rehome!
        outbound
            .executed(proto::Executed {
                attempt: assign.attempt.clone(),
                usage: Some(proto::ResourceUsage::default()),
                kill: None,
                status: None,
                exit_code: 0,
                started: None,
                finished: None,
            })
            .await?;
        outbound
            .completed(proto::Completed {
                input_fetch: None,
                attempt: assign.attempt.clone(),
                outcome: Some(CompletedOutcome::Result(ActionResult::default())),
            })
            .await?;

        assert!(matches!(
            recv_event(&mut events_rx).await?,
            SessionEvent::Rehome
        ));
        let SessionEvent::Disconnected { ack, .. } = recv_event(&mut events_rx).await? else {
            return Err("expected Disconnected".into());
        };
        let _ = ack.send(());

        // Stop the worker before it keeps retrying against the handing-off controller.
        stop.notify_one();
        client_task.await??;

        // Verify worker_lost fired cleanly and drain is now complete.
        let snap = wait_for_snapshot(&controller, |s| s.workers.is_empty()).await?;
        assert!(snap.workers.is_empty());
        controller.refresh_drain(true, &mut drain).await?;
        assert!(drain.complete);

        // A new worker attempting to register during handoff gets FAILED_PRECONDITION.
        let channel = Endpoint::from_shared(format!("http://{addr}"))?
            .connect()
            .await?;
        let mut raw_client = WorkerServiceClient::new(channel);
        let req_stream = stream::iter(vec![proto::WorkerMessage {
            effective_max_inflight: None,
            kind: Some(WorkerKind::Register(sample_register("inst-late"))),
        }]);
        let err = raw_client
            .connect(req_stream)
            .await
            .expect_err("registration during handoff must fail");
        assert_eq!(err.code(), Code::FailedPrecondition);

        controller.shutdown().await?;
        actor_task.await?;
        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn abrupt_worker_disconnect_fires_worker_lost_and_requeues_attempt() -> TestResult {
        let (controller, actor_task) = spawn_controller(
            make_scheduler(test_policy()),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );
        let (addr, server_task) =
            spawn_worker_server(WorkerGrpcService::with_defaults(controller.clone())).await?;

        let mut crashed = connect_raw_worker(addr, "inst-crash").await?;

        // Dispatch an operation and have the worker accept it.
        let mut watch = controller
            .execute(exec_spec("operations/crash-op", b"crash-op", None))
            .await?;
        let Some(ControllerKind::Assign(assign)) =
            crashed.inbound.message().await?.and_then(|m| m.kind)
        else {
            return Err("expected Assign frame".into());
        };
        crashed
            .tx
            .send(proto::WorkerMessage {
                effective_max_inflight: None,
                kind: Some(WorkerKind::Accept(proto::Accept {
                    attempt: assign.attempt,
                })),
            })
            .await?;
        let _ = tokio::time::timeout(Duration::from_secs(5), watch.changed()).await??;
        let _ = wait_for_snapshot(&controller, |s| {
            s.workers.len() == 1 && s.executing.len() == 1
        })
        .await?;

        // Abruptly drop BOTH client sides (simulating a worker crash / TCP RST).
        drop(crashed);

        // Controller MUST observe worker_lost, evict the crashed worker, and requeue the attempt!
        let after_crash = wait_for_snapshot(&controller, |s| {
            s.workers.is_empty() && s.queued.len() == 1 && s.executing.is_empty()
        })
        .await?;
        assert!(after_crash.workers.is_empty());
        assert_eq!(after_crash.queued.len(), 1);

        // A replacement worker immediately receives and completes the requeued operation.
        let mut rescue = LiveSessionClient::spawn(addr, session_config("inst-rescue"));
        let SessionEvent::Registered { outbound, .. } = recv_event(&mut rescue.events).await?
        else {
            return Err("expected rescue Registered".into());
        };
        let SessionEvent::Assign(rescue_assign) = recv_event(&mut rescue.events).await? else {
            return Err("expected rescue Assign".into());
        };
        assert_eq!(
            rescue_assign.operation,
            crate::actor::test_operation_name("operations/crash-op").as_str()
        );
        outbound.accept(&rescue_assign.attempt).await?;
        outbound
            .executed(proto::Executed {
                attempt: rescue_assign.attempt.clone(),
                usage: Some(proto::ResourceUsage::default()),
                kill: None,
                status: None,
                exit_code: 0,
                started: None,
                finished: None,
            })
            .await?;
        outbound
            .completed(proto::Completed {
                input_fetch: None,
                attempt: rescue_assign.attempt,
                outcome: Some(CompletedOutcome::Result(ActionResult {
                    exit_code: 0,
                    stdout_raw: RawBytes::from_static(b"rescued"),
                    ..Default::default()
                })),
            })
            .await?;

        let terminal = wait_terminal(&mut watch).await?;
        assert_eq!(terminal.update, OperationUpdate::Completed);
        assert_eq!(
            terminal.result.as_ref().map(|r| r.stdout_raw.as_ref()),
            Some(&b"rescued"[..])
        );

        rescue.stop_and_join().await?;
        controller.shutdown().await?;
        actor_task.await?;
        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn rejects_invalid_first_frame_invalid_register_and_duplicate_register() -> TestResult {
        let test_clock = Arc::new(TestClock::new(Timestamp::from_unix_millis(1_000)));
        let (controller, actor_task) = spawn_controller(
            make_scheduler(test_policy()),
            Arc::clone(&test_clock),
            ActorConfig::default(),
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );
        let svc_config = WorkerServiceConfig {
            keepalive_interval: NonZeroDuration::from_secs(5),
            registration_timeout: NonZeroDuration::from_secs(2),
            small_blob_max_bytes: 0,
            tree_resolve_max_bytes: 0,
        };
        let svc_clock = Arc::clone(&test_clock);
        let dyn_clock: Arc<dyn Clock> = svc_clock;
        let (addr, server_task) = spawn_worker_server(WorkerGrpcService::with_clock(
            controller.clone(),
            svc_config,
            dyn_clock,
        ))
        .await?;

        let channel = Endpoint::from_shared(format!("http://{addr}"))?
            .connect()
            .await?;
        let mut client = WorkerServiceClient::new(channel);

        let err = client
            .connect(stream::empty())
            .await
            .expect_err("empty stream must fail");
        assert_eq!(err.code(), Code::InvalidArgument);

        let mut unknown_fleet = sample_register("inst-bad-fleet");
        unknown_fleet.fleet = "does-not-exist".to_owned();
        let mut missing_cap = sample_register("inst-no-cap");
        missing_cap.capacity = None;
        let invalid_frames = [
            (
                "KeepAlive as first frame",
                Some(WorkerKind::KeepAlive(proto::KeepAlive::default())),
            ),
            ("empty first frame", None),
            ("unknown fleet", Some(WorkerKind::Register(unknown_fleet))),
            ("missing capacity", Some(WorkerKind::Register(missing_cap))),
        ];
        for (case, kind) in invalid_frames {
            let err = client
                .connect(stream::iter([proto::WorkerMessage {
                    effective_max_inflight: None,
                    kind,
                }]))
                .await
                .expect_err(case);
            assert_eq!(err.code(), Code::InvalidArgument, "{case}");
        }

        let (_silent_tx, silent_rx) = mpsc::channel::<proto::WorkerMessage>(1);
        let silent_stream = stream::unfold(silent_rx, |mut rx| async move {
            rx.recv().await.map(|msg| (msg, rx))
        });
        let mut timeout_client = client.clone();
        let timeout_call = tokio::spawn(async move { timeout_client.connect(silent_stream).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        test_clock.advance(Duration::from_secs(3));
        let timeout_err = timeout_call
            .await?
            .expect_err("silent stream must time out");
        assert_eq!(timeout_err.code(), Code::DeadlineExceeded);

        let (dup_tx, dup_rx) = mpsc::channel::<proto::WorkerMessage>(4);
        dup_tx
            .send(proto::WorkerMessage {
                effective_max_inflight: None,
                kind: Some(WorkerKind::Register(sample_register("inst-dup"))),
            })
            .await?;
        let dup_stream = stream::unfold(dup_rx, |mut rx| async move {
            rx.recv().await.map(|msg| (msg, rx))
        });
        let mut dup_inbound = client.connect(dup_stream).await?.into_inner();
        let first = dup_inbound.message().await?.ok_or("expected Registered")?;
        assert!(matches!(first.kind, Some(ControllerKind::Registered(_))));

        dup_tx
            .send(proto::WorkerMessage {
                effective_max_inflight: None,
                kind: Some(WorkerKind::Register(sample_register("inst-dup"))),
            })
            .await?;
        let proto_err = dup_inbound
            .message()
            .await
            .expect_err("duplicate Register must fail stream with INVALID_ARGUMENT");
        assert_eq!(proto_err.code(), Code::InvalidArgument);

        let snap = wait_for_snapshot(&controller, |s| s.workers.is_empty()).await?;
        assert!(snap.workers.is_empty());

        controller.shutdown().await?;
        actor_task.await?;
        server_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn overlapping_renewal_generations_coexist_and_dropping_gen1_never_evicts_gen2()
    -> TestResult {
        let (controller, actor_task) = spawn_controller(
            make_scheduler(test_policy()),
            SystemClock::new(),
            ActorConfig::default(),
            LearnedSlot::empty(),
            crate::actor::test_runtime(),
        );
        let (addr, server_task) =
            spawn_worker_server(WorkerGrpcService::with_defaults(controller.clone())).await?;

        // Connect gen1 and gen2 for the EXACT SAME (small, inst-renew) concurrently.
        let gen1 = connect_raw_worker(addr, "inst-renew").await?;
        let mut gen2 = connect_raw_worker(addr, "inst-renew").await?;

        assert!(gen1.worker_id.starts_with("inst-renew-"));
        assert!(gen2.worker_id.starts_with("inst-renew-"));
        assert_ne!(gen1.worker_id, gen2.worker_id);

        let both = wait_for_snapshot(&controller, |s| s.workers.len() == 2).await?;
        assert_eq!(both.workers.len(), 2);

        // Drop gen1 abruptly; gen2 must remain connected and healthy!
        drop(gen1);

        let only_gen2 = wait_for_snapshot(&controller, |s| s.workers.len() == 1).await?;
        assert_eq!(only_gen2.workers.len(), 1);
        assert_eq!(only_gen2.workers[0].id.as_str(), gen2.worker_id);

        // Execute an action and confirm gen2 receives, runs, and completes it cleanly.
        let mut watch = controller
            .execute(exec_spec("operations/gen2-op", b"gen2-op", None))
            .await?;
        let Some(ControllerKind::Assign(assign)) =
            gen2.inbound.message().await?.and_then(|m| m.kind)
        else {
            return Err("expected Assign frame on gen2".into());
        };
        gen2.tx
            .send(proto::WorkerMessage {
                effective_max_inflight: None,
                kind: Some(WorkerKind::Accept(proto::Accept {
                    attempt: assign.attempt.clone(),
                })),
            })
            .await?;
        gen2.tx
            .send(proto::WorkerMessage {
                effective_max_inflight: None,
                kind: Some(WorkerKind::Executed(proto::Executed {
                    attempt: assign.attempt.clone(),
                    usage: Some(proto::ResourceUsage::default()),
                    kill: None,
                    status: None,
                    exit_code: 0,
                    started: None,
                    finished: None,
                })),
            })
            .await?;
        gen2.tx
            .send(proto::WorkerMessage {
                effective_max_inflight: None,
                kind: Some(WorkerKind::Completed(proto::Completed {
                    input_fetch: None,
                    attempt: assign.attempt,
                    outcome: Some(CompletedOutcome::Result(ActionResult {
                        exit_code: 0,
                        stdout_raw: RawBytes::from_static(b"gen2-ok"),
                        ..Default::default()
                    })),
                })),
            })
            .await?;

        let terminal = wait_terminal(&mut watch).await?;
        assert_eq!(terminal.update, OperationUpdate::Completed);
        assert_eq!(
            terminal.result.as_ref().map(|r| r.stdout_raw.as_ref()),
            Some(&b"gen2-ok"[..])
        );

        drop(gen2);
        let empty = wait_for_snapshot(&controller, |s| s.workers.is_empty()).await?;
        assert!(empty.workers.is_empty());

        controller.shutdown().await?;
        actor_task.await?;
        server_task.abort();
        Ok(())
    }
}
