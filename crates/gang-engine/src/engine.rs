//! Inherent native execution [`Engine`] controller and worker entrypoints (`§6.1`, `§6.2`).
//!
//! [`Engine`] wires together the single-owner [`Scheduler`] actor (`controller` + `actor`),
//! REAPI v2 and `leadingterm.gang.worker.v1` gRPC services, the `serve` HTTP/1.1 + HTTP/2
//! connection loop with `RequestGate` admission, `BuildObserverLayer`, `HandOff`, term-spanning
//! [`LearnedSlot`] persistence, and the process-lifetime [`EngineWorker`] runtime with
//! `gang-tls` dialing.

use gang_spi::UploadSessionStore;
use std::convert::Infallible;
use std::future::Future;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use gang_clock::{Clock, SystemClock, Tick, Timestamp};
use gang_config::{ActionsConfig, Http2Config, OpenFileLimit, ScalingConfig};
use gang_scheduler::{Learned, PolicyError, RatesError, Scheduler, SchedulerPolicy};
use gang_spi::{
    ActionStore, ActionsView, ApiRequestBody, ApiService, BoxedError, ContentStore,
    ControllerConnections, ControllerDrain, ControllerEndpoints, ControllerReady, ControllerSpec,
    ControllerStores, EngineStore, FleetSupply, LearnedChange, LearnedHistory, ListingLimits,
    ObservationSink, PortError, ReplacementReason, RequestGate, SchedulerPort, SchedulerSnapshot,
    SchedulerWorker, WorkerSpec, WorkerStores, WorkerTls,
};
use gang_tls::{Alpn, ClientIdentity, ConnectorSettings, Dialer, ServerTrust, TlsConnector};
use gang_types::{
    CertificatePem, FleetCatalog, FleetName, InstanceId, NonZeroDuration, PrivateKeyPem,
    SaturatingInto, Url, WorkerId,
};
use http::{Request, Response};
use http_body_util::BodyExt;
use opentelemetry::global;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tonic::service::Routes;
use tonic::transport::Endpoint;
use tower::{Service, service_fn};

use crate::actor::{ActorConfig, ControllerRuntime};
use crate::cache_limit::{self, CacheAdmission};
use crate::config::{EngineConfig, EngineConfigError};
use crate::controller::{ControllerHandle, LearnedSlot, spawn_controller};
use crate::handoff::HandOff;
use crate::observer::BuildObserverLayer;
use crate::reapi_ac::ActionCacheService;
use crate::reapi_bytestream::{ByteStreamConfig, ByteStreamService};
use crate::reapi_capabilities::{CapabilitiesConfig, CapabilitiesService};
use crate::reapi_cas::{CasConfig, CasService, InflightBlobBudget};
use crate::reapi_execution::{ExecutionService, ExecutionServiceConfig};
use crate::reapi_inline::Inliner;
use crate::serve::{Listener, ScopedRoutes, ServeShutdown, serve};
use crate::transport::ListenerBudget;
use crate::worker::{DEFAULT_WORKER_MAX_MESSAGE_SIZE, WorkerRuntimeSpec};
use crate::worker_service::{WorkerGrpcService, WorkerServiceConfig};
use crate::worker_session::{ConnectError, ConnectedChannel, SessionConnector};
use crate::worker_tree::{WorkerTreeService, tree_resolve_limit};

/// Overlapping worker generations per physical instance (e.g. during certificate renewal).
const WORKER_GENERATIONS: u64 = 2;

/// Maximum concurrent connections one worker opens to the controller's worker listener.
const WORKER_CONNECTIONS: u64 = 3;

/// Timeout waiting for an HTTP/2 keepalive PING acknowledgement on worker connections.
const WORKER_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// Poll interval used when waiting for draining workers to finish after listener streams end.
const HANDOFF_DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Inputs required to run a controller term on [`Engine`], mirroring `gang_spi::ControllerSpec`
/// with typed [`ControllerStores`] (`§3.1`, `§6.1`).
#[derive(Clone)]
pub struct EngineControllerSpec<'a, C, A, U> {
    /// Shared action scheduling and enforcement policy.
    pub actions: Arc<ActionsConfig>,
    /// Shared rate estimation and scaling policy.
    pub scaling: Arc<ScalingConfig>,
    /// Injected controller clock shared with timers, observations, and snapshots.
    pub clock: Arc<dyn Clock>,
    /// Bound on control-plane enqueueing before returning [`PortError::Unavailable`].
    pub control_acquire_timeout: NonZeroDuration,
    /// Shared validity used to fence the worker retirement protocol.
    pub retirement_fence: Option<gang_spi::Fence>,
    /// Durable registration gate for provider-managed worker incarnations.
    pub worker_admission: Option<Arc<dyn gang_spi::WorkerAdmission>>,
    /// Typed content and action stores served by the controller.
    pub stores: ControllerStores<C, A, U>,
    /// Configured fleets in preference order.
    pub fleets: &'a FleetCatalog,
    /// Maximum dispatchable instances per fleet, in catalog order.
    pub dispatch_limits: &'a [u32],
    /// Maximum aggregate workers across all configured fleets.
    pub max_workers: u64,
    /// Timeout before a zero-watcher operation is dropped or cancelled.
    pub client_action_timeout: Duration,
    /// Maximum elapsed time for one attempt, including input and output transfers.
    pub attempt_budget: Duration,
    /// Build and traffic observation sink.
    pub observations: &'a ObservationSink,
}

impl<C, A, U> std::fmt::Debug for EngineControllerSpec<'_, C, A, U>
where
    C: std::fmt::Debug,
    A: std::fmt::Debug,
    U: std::fmt::Debug,
{
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EngineControllerSpec")
            .field("actions", &self.actions)
            .field("scaling", &self.scaling)
            .field("control_acquire_timeout", &self.control_acquire_timeout)
            .field("stores", &self.stores)
            .field("fleets", &self.fleets)
            .field("max_workers", &self.max_workers)
            .field("client_action_timeout", &self.client_action_timeout)
            .field("attempt_budget", &self.attempt_budget)
            .field("observations", &self.observations)
            .finish_non_exhaustive()
    }
}

/// Errors produced directly by [`Engine`] construction, controller setup, or worker TLS dialing.
#[derive(Debug, thiserror::Error, gang_spi::PortFailure)]
pub enum EngineError {
    /// Invalid engine configuration or endpoint mismatch.
    #[error(transparent)]
    #[failure(config)]
    Config(#[from] EngineConfigError),
    /// A controller term is already active on this [`Engine`].
    #[error("the controller is already serving")]
    #[failure(config)]
    AlreadyServing,
    /// The controller is not currently serving.
    #[error("the controller is not serving")]
    NotServing,
    /// Scheduler policy or fleet catalog failed validation.
    #[error("invalid scheduler policy: {0}")]
    #[failure(config)]
    Policy(#[from] PolicyError),
    /// Scaling rate table sizing exceeded memory bounds.
    #[error("invalid scaling rate configuration: {0}")]
    #[failure(config)]
    Rates(#[from] RatesError),
    /// A worker TLS certificate or key file could not be read.
    #[error("cannot read the worker tls file {}", path.display())]
    #[failure(config)]
    WorkerTlsFile {
        /// Path to the unreadable TLS file.
        path: PathBuf,
        /// Underlying OS I/O error.
        #[source]
        source: std::io::Error,
    },
    /// A worker TLS file was not valid PEM of its expected kind.
    #[error("the worker tls file {} is malformed", path.display())]
    #[failure(config)]
    WorkerTlsPem {
        /// Path to the malformed PEM file.
        path: PathBuf,
        /// PEM parsing error.
        #[source]
        source: gang_types::PemError,
    },
    /// The worker TLS client connector could not be constructed.
    #[error("the worker tls client cannot be built")]
    #[failure(config)]
    WorkerTls(#[source] gang_tls::TransportError),
    /// Worker controller endpoint URI could not be converted for `tonic`.
    #[error("invalid worker endpoint URI: {0}")]
    #[failure(config)]
    EndpointUri(String),
    /// Reading OS entropy for per-term `attempt_seed` failed.
    #[error("failed to read OS entropy: {0}")]
    Entropy(String),
}

/// `gang-tls`-backed [`SessionConnector`] dialing a controller's worker endpoint (`§6.2`).
#[derive(Clone)]
pub struct TlsSessionConnector {
    endpoint: Endpoint,
    dialer: Dialer,
    has_tls: bool,
}

impl std::fmt::Debug for TlsSessionConnector {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TlsSessionConnector")
            .field("uri", &self.endpoint.uri())
            .field("has_tls", &self.has_tls)
            .finish_non_exhaustive()
    }
}

impl TlsSessionConnector {
    /// Creates a connector from a configured `tonic` [`Endpoint`] and `gang-tls` [`Dialer`].
    #[must_use]
    pub const fn new(endpoint: Endpoint, dialer: Dialer, has_tls: bool) -> Self {
        Self {
            endpoint,
            dialer,
            has_tls,
        }
    }

    /// Builds a [`TlsSessionConnector`] from `worker_endpoint`, [`WorkerTls`], and connection
    /// timeouts.
    ///
    /// # Errors
    ///
    /// Returns [`EngineError`] if the endpoint scheme mismatches `tls`, lacks a host, or any TLS
    /// file cannot be read or parsed.
    pub fn from_tls(
        worker_endpoint: &Url,
        tls: WorkerTls<'_>,
        connect_timeout: NonZeroDuration,
        keepalive_interval: Duration,
    ) -> Result<Self, EngineError> {
        if tls.scheme() != worker_endpoint.scheme() {
            return Err(EngineError::Config(EngineConfigError::WorkerEndpointTls {
                expected: tls.scheme(),
            }));
        }
        let has_tls = !matches!(tls, WorkerTls::Plain);
        let dialer = build_dialer(tls, connect_timeout)?.with_tcp_keepalive(keepalive_interval);
        let endpoint = build_controller_endpoint(
            worker_endpoint,
            has_tls,
            connect_timeout.get(),
            keepalive_interval,
        )?;
        Ok(Self::new(endpoint, dialer, has_tls))
    }
}

impl SessionConnector for TlsSessionConnector {
    async fn connect(&mut self) -> Result<ConnectedChannel, ConnectError> {
        let channel = self
            .endpoint
            .clone()
            .connect_with_connector(self.dialer.clone())
            .await
            .map_err(|err| ConnectError::from_transport(Box::new(err)))?;
        let revoked = self.has_tls.then(|| self.dialer.revoked().clone());
        // The relay's own connection dials on its first read, never in the session's connect.
        let relay = Some(
            self.endpoint
                .clone()
                .connect_with_connector_lazy(self.dialer.clone()),
        );
        Ok(ConnectedChannel {
            channel,
            revoked,
            relay,
        })
    }
}

type StoreUsageFn = Arc<dyn Fn(&mut Vec<EngineStore>) + Send + Sync>;

#[derive(Clone)]
struct LiveController {
    handle: ControllerHandle,
    handoff: HandOff,
    store_usage: StoreUsageFn,
}

/// Native execution engine coordinating controller terms, gRPC/HTTP serving, and worker sessions
/// (`§6.1`, `§6.2`).
pub struct Engine {
    data_plane: Option<tokio::runtime::Handle>,
    config: EngineConfig,
    worker_endpoint: Url,
    learned: LearnedSlot,
    live: Arc<Mutex<Option<LiveController>>>,
    active: Arc<AtomicBool>,
    admission_metrics: OnceLock<vfs_store::ResidentAdmissionMetrics>,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Engine")
            .field("worker_endpoint", &self.worker_endpoint)
            .field("learned", &self.learned)
            .field("active", &self.active.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// RAII guard releasing the single-controller-term claim, clearing live state, and aborting an
/// unjoined actor task if [`Engine::run_controller`] exits early or its future is dropped.
struct ControllerTermGuard {
    live: Arc<Mutex<Option<LiveController>>>,
    actor_task: Option<JoinHandle<()>>,
}

impl ControllerTermGuard {
    fn finish_actor(&mut self) -> Option<JoinHandle<()>> {
        *self.live.lock() = None;
        self.actor_task.take()
    }
}

impl Drop for ControllerTermGuard {
    fn drop(&mut self) {
        *self.live.lock() = None;
        if let Some(task) = self.actor_task.take() {
            task.abort();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ConnectionLimits {
    public: NonZeroUsize,
    worker: NonZeroUsize,
}

fn compute_connection_limits(
    max_public_connections: NonZeroUsize,
    max_workers: u64,
) -> ConnectionLimits {
    let worker_limit: usize = max_workers
        .saturating_mul(WORKER_GENERATIONS)
        .saturating_mul(WORKER_CONNECTIONS)
        .saturating_into();
    ConnectionLimits {
        public: max_public_connections,
        worker: NonZeroUsize::new(worker_limit).unwrap_or(NonZeroUsize::MIN),
    }
}

/// The ledger-backed budgets of the controller's public and worker listeners, sized for every
/// connection they can hold.
fn transport_budgets(
    http2: &Http2Config,
    limits: ConnectionLimits,
) -> Result<(ListenerBudget, ListenerBudget), PortError> {
    ListenerBudget::controller(
        http2,
        limits.public,
        limits.worker,
        &global::meter("gang.http2"),
    )
    .map_err(EngineConfigError::from)
    .map_err(PortError::from)
}

impl Engine {
    /// Validates `config` and constructs an [`Engine`] without starting a controller or worker.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Config`] if `worker_endpoint` is absent, lacks a host, or uses a
    /// scheme other than `grpc` / `grpcs`.
    pub fn try_new(config: EngineConfig) -> Result<Self, PortError> {
        let worker_endpoint = config.resolve_worker_endpoint().map_err(PortError::from)?;
        Ok(Self {
            config,
            worker_endpoint,
            data_plane: None,
            learned: LearnedSlot::empty(),
            live: Arc::new(Mutex::new(None)),
            active: Arc::new(AtomicBool::new(false)),
            admission_metrics: OnceLock::new(),
        })
    }

    /// Chooses the runtime owning public accept, TLS, HTTP/2 and cache I/O tasks.
    /// Omitted, controller entrypoints use the current runtime.
    #[must_use]
    pub fn with_data_plane(mut self, data_plane: tokio::runtime::Handle) -> Self {
        self.data_plane = Some(data_plane);
        self
    }

    /// Returns the dialable worker listener endpoint configured for this engine.
    #[must_use]
    pub fn endpoints(&self) -> ControllerEndpoints {
        ControllerEndpoints {
            worker: self.worker_endpoint.clone(),
        }
    }

    /// Returns the synchronous maximum encoded byte size of one [`LearnedHistory`] record (`§6.1`).
    ///
    /// Available from controller readiness through drain and after [`Self::run_controller`] exits.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] before the controller initializes learned state.
    pub fn learned_history_byte_limit(&self) -> Result<NonZeroUsize, PortError> {
        self.learned.learned_history_byte_limit()
    }

    /// Replaces `into` with the learned-history changes since the previous call or restore,
    /// from live or post-exit retained state.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if no learned state is live or retained.
    pub async fn learned_history_changes(
        &self,
        now: Timestamp,
        into: &mut Vec<LearnedChange>,
    ) -> Result<(), PortError> {
        self.learned.learned_history_changes(now, into).await
    }

    /// Restores compatible learned histories into live or retained learned state.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] if no learned state is live or retained, or
    /// [`PortError::Backend`] if restoration fails.
    pub async fn restore_learned_history(
        &self,
        now: Timestamp,
        records: &[LearnedHistory],
    ) -> Result<(), PortError> {
        self.learned.restore_learned_history(now, records).await
    }

    /// Reads the connected workers, queued/executing demand, and store usage into `into`.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] when the controller is not serving or control acquisition
    /// times out.
    pub async fn snapshot(&self, into: &mut SchedulerSnapshot) -> Result<(), PortError> {
        let live = self.live_controller()?;
        live.handle.snapshot(into).await?;
        (live.store_usage)(&mut into.stores);
        Ok(())
    }

    /// Lists running and queued actions bounded by `limits` into `into`.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] when the controller is not serving or control acquisition
    /// times out.
    pub async fn actions(
        &self,
        limits: ListingLimits,
        into: &mut ActionsView,
    ) -> Result<(), PortError> {
        let live = self.live_controller()?;
        live.handle.actions(limits, into).await
    }

    /// Sets or clears persistent physical drain intent for `(fleet, instance)`.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] when the controller is not serving or control acquisition
    /// times out, or [`PortError::Backend`] if `fleet` is unknown. Returns [`PortError::Rejected`]
    /// if retirement prevents the worker from resuming assignments.
    pub async fn set_draining(
        &self,
        fleet: &FleetName,
        instance: &InstanceId,
        draining: bool,
    ) -> Result<(), PortError> {
        let live = self.live_controller()?;
        live.handle.set_draining(fleet, instance, draining).await
    }

    /// Retains physical drain intents seen in `live`, allowing `grace` of absence.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] when the controller is not serving or control acquisition
    /// times out.
    pub async fn retain_drains(
        &self,
        now: Tick,
        grace: Duration,
        live: &[(&FleetName, &FleetSupply)],
    ) -> Result<(), PortError> {
        let controller = self.live_controller()?;
        controller
            .handle
            .retain_drains_from_supply(now, grace, live)
            .await
    }

    /// Begins cooperative handoff (`GOAWAY` on pre-handoff public connections, worker drain) and
    /// refreshes `into`, releasing worker-store listeners once no worker retains attempts and all
    /// pre-handoff public streams are complete.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Unavailable`] when the controller is not serving or control acquisition
    /// times out, or [`PortError::Backend`] if drain projection fails.
    pub async fn hand_off(&self, into: &mut ControllerDrain) -> Result<(), PortError> {
        let live = self.live_controller()?;
        live.handoff.begin();
        live.handle
            .hand_off(live.handoff.public_complete(), into)
            .await?;
        if into.workers.is_empty() && into.complete {
            live.handoff.release_workers();
        }
        Ok(())
    }

    /// Builds and runs one controller term, serving the supplied public and worker connections
    /// until both connection streams end and drain completes.
    ///
    /// Signals `ready` after the controller actor and routes are constructed and live state is
    /// published, before serving connections. On exit, cooperatively shuts down the actor and
    /// joins its task so [`LearnedSlot`] holds `Retained` state before returning. Dropping the
    /// returned future immediately clears live state, aborts the actor task, and closes all
    /// connections.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Config`] if another controller term is already active or the
    /// policy/catalog is invalid, or [`PortError`] if serving fails.
    pub async fn run_controller<
        C: ContentStore,
        A: ActionStore,
        U: UploadSessionStore,
        P: RequestGate,
        W: RequestGate,
        Api: ApiService,
    >(
        &self,
        spec: &EngineControllerSpec<'_, C, A, U>,
        connections: ControllerConnections<P, W, Api>,
        ready: ControllerReady,
    ) -> Result<(), PortError> {
        if self
            .active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(PortError::config(EngineError::AlreadyServing));
        }

        let mut term_guard = ControllerTermGuard {
            live: Arc::clone(&self.live),
            actor_task: None,
        };

        raise_open_file_limit(self.config.max_open_files);

        let learned = match self.learned.take_retained() {
            Some(retained) => retained,
            None => Learned::new(&spec.actions, &spec.scaling, spec.fleets.len())
                .map_err(|err| PortError::from(EngineError::Rates(err)))?,
        };
        let policy = build_scheduler_policy(&self.config, spec)?;
        let limits = compute_connection_limits(self.config.http2.max_connections, spec.max_workers);
        let (public_budget, worker_budget) = transport_budgets(&self.config.http2, limits)?;
        let mut scheduler = Scheduler::new(policy, spec.fleets, learned)
            .map_err(|err| PortError::from(EngineError::Policy(err)))?;
        scheduler
            .set_dispatch_limits(spec.dispatch_limits)
            .map_err(|err| PortError::from(EngineError::Policy(err)))?;

        let handoff = HandOff::new();
        let actor_config = ActorConfig {
            scheduler_queue_depth: self.config.scheduler_queue_depth,
            scheduler_batch: self.config.scheduler_batch,
            worker_outbound_depth: self.config.worker_outbound_depth,
            assign_inline_max: self.config.assign_inline_max,
        };
        let content = Arc::clone(&spec.stores.content);
        let runtime = ControllerRuntime {
            observations: Some(spec.observations.clone()),
            handoff: Some(handoff.clone()),
            control_acquire_timeout: Some(spec.control_acquire_timeout),
            retirement_fence: spec.retirement_fence.clone(),
            meter: opentelemetry::global::meter("gang.scheduler"),
            metrics_interval: self.config.metrics_interval,
            invalidate_existence: Some(Arc::new(move |digests| {
                content.invalidate_existence(digests);
            })),
        };
        let (mut handle, actor_task) = spawn_controller(
            scheduler,
            Arc::clone(&spec.clock),
            actor_config,
            self.learned.clone(),
            runtime,
        );
        handle.set_worker_admission(spec.worker_admission.clone());
        term_guard.actor_task = Some(actor_task);

        let (public_routes, worker_routes, bytestream_shutdowns) = build_controller_routes(
            &self.config,
            spec,
            &handle,
            &handoff,
            self.data_plane.clone(),
            connections.api,
        );
        let store_usage = make_store_usage_fn(&spec.stores);

        *self.live.lock() = Some(LiveController {
            handle: handle.clone(),
            handoff: handoff.clone(),
            store_usage,
        });
        ready.signal();

        let serve_result = serve_controller(
            &self.config,
            self.data_plane
                .clone()
                .unwrap_or_else(tokio::runtime::Handle::current),
            connections.public,
            connections.worker,
            public_routes,
            worker_routes,
            public_budget,
            worker_budget,
            Arc::clone(&spec.clock),
            spec.observations.clone(),
            &handle,
            &handoff,
        )
        .await;

        let _ = handle.shutdown().await;
        if let Some(task) = term_guard.finish_actor() {
            let _ = task.await;
        }
        for bytestream in bytestream_shutdowns {
            bytestream.shutdown().await;
        }
        spec.stores.content.shutdown().await;
        serve_result
    }
}

/// Process-lifetime worker opened by [`Engine::open_worker`] (`SchedulerPort::Worker`).
pub struct EngineWorker {
    worker: crate::worker::Worker<SystemClock>,
    worker_endpoint: Url,
}

impl SchedulerWorker for EngineWorker {
    async fn run<C: ContentStore, Ac: ActionStore>(
        self,
        stores: WorkerStores<C, Ac>,
        tls: WorkerTls<'_>,
        stop: impl Future<Output = ()> + Send,
    ) -> Result<Self, PortError> {
        let Self {
            worker,
            worker_endpoint,
        } = self;
        let connect_timeout = NonZeroDuration::from(worker.spec().worker.connect_timeout);
        let keepalive_interval = worker.spec().worker.keepalive_interval.get();
        let connector = match TlsSessionConnector::from_tls(
            &worker_endpoint,
            tls,
            connect_timeout,
            keepalive_interval,
        ) {
            Ok(connector) => connector,
            Err(error) => {
                worker.close().await;
                return Err(PortError::from(error));
            }
        };
        let worker = worker
            .run(stores, connector, stop)
            .await
            .map_err(PortError::from)?;
        Ok(Self {
            worker,
            worker_endpoint,
        })
    }

    async fn close(self) {
        self.worker.close().await;
    }
}

impl Engine {
    /// Opens one process-lifetime native worker bound to [`Self::endpoints`].
    ///
    /// Takes (or adopts `fast_cas_lock`) the exclusive `DiskCas` directory lock once before
    /// touching `<work>`, `.graveyard`, or `<trees>`, sweeps crash leftovers under
    /// `spec.work_directory` once, and returns an [`EngineWorker`] whose local caches stay warm
    /// across certificate-renewal generations.
    ///
    /// # Errors
    ///
    /// Returns [`PortError::Rejected`] with [`gang_spi::Rejection::CacheDirectoryLocked`]
    /// immediately when another live worker holds the cache directory lock, or [`PortError`] if
    /// worker setup fails.
    pub async fn open_worker(
        &self,
        spec: &WorkerRuntimeSpec,
        fast_cas_lock: Option<gang_os::DirectoryLock>,
    ) -> Result<EngineWorker, PortError> {
        raise_open_file_limit(self.config.max_open_files);
        let worker = crate::worker::Worker::open(spec.clone(), SystemClock::new(), fast_cas_lock)
            .await
            .map_err(PortError::from)?;
        Ok(EngineWorker {
            worker,
            worker_endpoint: self.worker_endpoint.clone(),
        })
    }

    fn live_controller(&self) -> Result<LiveController, PortError> {
        self.live
            .lock()
            .clone()
            .ok_or_else(|| PortError::unavailable(EngineError::NotServing))
    }
}

impl SchedulerPort for Engine {
    type Worker = EngineWorker;

    async fn operation_attribution(
        &self,
        id: gang_types::OperationId,
    ) -> Result<Option<gang_spi::OperationAttribution>, PortError> {
        self.live_controller()?
            .handle
            .operation_attribution(id)
            .await
    }

    fn learned_history_byte_limit(&self) -> Result<NonZeroUsize, PortError> {
        Self::learned_history_byte_limit(self)
    }

    async fn learned_history_changes(
        &self,
        now: Timestamp,
        into: &mut Vec<LearnedChange>,
    ) -> Result<(), PortError> {
        Self::learned_history_changes(self, now, into).await
    }

    async fn restore_learned_history(
        &self,
        now: Timestamp,
        records: &[LearnedHistory],
    ) -> Result<(), PortError> {
        Self::restore_learned_history(self, now, records).await
    }

    async fn snapshot(&self, into: &mut SchedulerSnapshot) -> Result<(), PortError> {
        Self::snapshot(self, into).await
    }

    async fn actions(
        &self,
        limits: ListingLimits,
        into: &mut ActionsView,
    ) -> Result<(), PortError> {
        Self::actions(self, limits, into).await
    }

    async fn set_draining(
        &self,
        fleet: &FleetName,
        instance: &InstanceId,
        draining: bool,
    ) -> Result<(), PortError> {
        Self::set_draining(self, fleet, instance, draining).await
    }

    async fn replace_instance(
        &self,
        fleet: &FleetName,
        instance: &InstanceId,
        reason: ReplacementReason,
    ) -> Result<(), PortError> {
        self.live_controller()?
            .handle
            .replace_instance(fleet, instance, None, reason)
            .await
    }

    async fn swap_instance(
        &self,
        fleet: &FleetName,
        instance: &InstanceId,
        standby: &WorkerId,
    ) -> Result<(), PortError> {
        self.live_controller()?
            .handle
            .replace_instance(fleet, instance, Some(standby), ReplacementReason::Rollout)
            .await
    }

    async fn retire_worker(
        &self,
        worker: &gang_types::WorkerId,
        incarnation: Timestamp,
    ) -> Result<Option<gang_spi::WorkerRetirementApproval>, PortError> {
        self.live_controller()?
            .handle
            .retire_worker(worker, incarnation)
            .await
    }

    async fn retain_drains(
        &self,
        now: Tick,
        grace: Duration,
        live: &[(&FleetName, &FleetSupply)],
    ) -> Result<(), PortError> {
        Self::retain_drains(self, now, grace, live).await
    }

    fn endpoints(&self) -> ControllerEndpoints {
        Self::endpoints(self)
    }

    async fn run_controller<
        C: ContentStore,
        Ac: ActionStore,
        U: UploadSessionStore,
        P: RequestGate,
        W: RequestGate,
        A: ApiService,
    >(
        &self,
        spec: &ControllerSpec<'_>,
        connections: ControllerConnections<P, W, A>,
        stores: ControllerStores<C, Ac, U>,
        ready: ControllerReady,
    ) -> Result<(), PortError> {
        let engine_spec = EngineControllerSpec {
            actions: Arc::clone(&spec.actions),
            scaling: Arc::clone(&spec.scaling),
            clock: Arc::clone(&spec.clock),
            control_acquire_timeout: spec.control_acquire_timeout,
            retirement_fence: spec.retirement_fence.clone(),
            worker_admission: spec.worker_admission.clone(),
            stores,
            fleets: spec.fleets,
            dispatch_limits: spec.dispatch_limits,
            max_workers: spec.max_workers,
            client_action_timeout: spec.client_action_timeout,
            attempt_budget: spec.attempt_budget,
            observations: spec.observations,
        };
        Self::run_controller(self, &engine_spec, connections, ready).await
    }

    async fn hand_off(&self, into: &mut ControllerDrain) -> Result<(), PortError> {
        Self::hand_off(self, into).await
    }

    async fn open_worker(
        &self,
        spec: &WorkerSpec,
        fast_cas_lock: Option<gang_os::DirectoryLock>,
    ) -> Result<Self::Worker, PortError> {
        let runtime_spec = WorkerRuntimeSpec {
            actions: Arc::clone(&spec.actions),
            input_trees: spec.input_trees,
            worker: self.config.worker.clone(),
            dedicated_tasks: self.config.worker_dedicated_tasks,
            memory_pool: spec.memory_pool.clone(),
            instance: spec.instance.clone(),
            instance_type: spec.instance_type.clone(),
            properties: spec.properties.clone(),
            lifetime: spec.lifetime,
            work_directory: spec.work_directory.clone(),
            retirement_marker: spec.retirement_marker.clone(),
            evacuation: spec.evacuation.clone(),
            fast_cas_directory: spec.fast_cas_directory.clone(),
            fast_cas_budget: spec.fast_cas_budget,
            admission_metrics: self
                .admission_metrics
                .get_or_init(|| {
                    let meter = opentelemetry::global::meter("gang.worker.cas");
                    crate::worker::register_admission_metrics(&meter)
                })
                .clone(),
            trees_directory: spec.trees_directory.clone(),
            entrypoint: spec.entrypoint.clone(),
            instance_name: String::new(),
            gang_version: env!("CARGO_PKG_VERSION").to_owned(),
            max_message_size: self
                .config
                .http2
                .max_message_size
                .max(DEFAULT_WORKER_MAX_MESSAGE_SIZE),
            remote_compression: gang_cas::Compression::Zstd,
        };
        Self::open_worker(self, &runtime_spec, fast_cas_lock).await
    }
}

fn build_scheduler_policy<C, A, U>(
    config: &EngineConfig,
    spec: &EngineControllerSpec<'_, C, A, U>,
) -> Result<SchedulerPolicy, PortError> {
    let mut seed_bytes = [0_u8; 8];
    getrandom::fill(&mut seed_bytes)
        .map_err(|err| PortError::from(EngineError::Entropy(err.to_string())))?;
    Ok(SchedulerPolicy {
        actions: (*spec.actions).clone(),
        scaling: *spec.scaling,
        expected_gang_version: env!("CARGO_PKG_VERSION").to_owned(),
        dispatch_ack_timeout: config.dispatch_ack_timeout.get(),
        dispatch_scan_limit: config.dispatch_scan_limit.get(),
        worker_timeout: config.worker_timeout.get(),
        client_action_timeout: spec.client_action_timeout,
        attempt_budget: spec.attempt_budget,
        attempt_seed: u64::from_be_bytes(seed_bytes),
        ..SchedulerPolicy::default()
    })
}

fn make_store_usage_fn<C: ContentStore, A: ActionStore, U>(
    stores: &ControllerStores<C, A, U>,
) -> StoreUsageFn {
    let content = Arc::clone(&stores.content);
    let actions = Arc::clone(&stores.actions);
    Arc::new(move |into: &mut Vec<EngineStore>| {
        into.clear();
        if let Some(usage) = content.usage() {
            into.push(usage);
        }
        if let Some(usage) = actions.usage() {
            into.push(usage);
        }
    })
}

/// Who a cache listener serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CacheAudience {
    /// Bazel clients, who may not write results of rootfs-pinned actions.
    Clients,
    /// Workers, who produce those results.
    Workers,
}

/// What the controller's cache and execution services serve output bytes with: its content, a
/// payload `budget`, the message size limit and the clock.
fn inliner<C: ContentStore, A, U>(
    stores: &ControllerStores<C, A, U>,
    budget: &InflightBlobBudget,
    config: &EngineConfig,
    clock: &Arc<dyn Clock>,
) -> Inliner<C> {
    Inliner::new(
        Arc::clone(&stores.content),
        budget.clone(),
        config.http2.max_message_size.as_u64(),
        Arc::clone(clock),
        &global::meter("gang.action_cache"),
    )
}

fn shared_cache_routes<C: ContentStore, A: ActionStore, U: UploadSessionStore>(
    stores: &ControllerStores<C, A, U>,
    budget: &InflightBlobBudget,
    config: &EngineConfig,
    clock: &Arc<dyn Clock>,
    audience: CacheAudience,
) -> (Routes, crate::reapi_bytestream::ByteStreamShutdown) {
    let limit = config.http2.max_message_size.get().as_usize();
    let cas_config = CasConfig {
        max_batch_total_size_bytes: config.http2.max_message_size,
        ..CasConfig::default()
    };
    let bytestream_config = ByteStreamConfig {
        read_chunk: config.read_chunk,
        ..ByteStreamConfig::default()
    };
    let mut action_cache = ActionCacheService::new(
        Arc::clone(&stores.actions),
        inliner(stores, budget, config, clock),
    );
    if audience == CacheAudience::Clients {
        action_cache = action_cache.guarding_pins();
    }
    let action_cache = action_cache
        .into_server()
        .max_decoding_message_size(limit)
        .max_encoding_message_size(limit);
    let cas = CasService::new(Arc::clone(&stores.content), budget.clone(), cas_config)
        .into_server()
        .max_decoding_message_size(limit)
        .max_encoding_message_size(limit);
    let bytestream_service = ByteStreamService::new(
        Arc::clone(&stores.content),
        Arc::clone(&stores.uploads),
        budget.for_streaming(),
        bytestream_config,
    );
    let bytestream_shutdown = bytestream_service.shutdown_handle();
    let bytestream = bytestream_service
        .into_server()
        .max_decoding_message_size(limit)
        .max_encoding_message_size(limit);
    let routes = Routes::builder()
        .routes()
        .add_service(action_cache)
        .add_service(cas)
        .add_service(bytestream);
    (routes, bytestream_shutdown)
}

fn limit_cache_routes(routes: Routes, admission: Arc<CacheAdmission>) -> Router {
    routes
        .into_axum_router()
        .reset_fallback()
        .layer(axum::middleware::from_fn_with_state(
            admission,
            cache_limit::admit,
        ))
}

/// Serves stateless cache RPCs until intake ends, then drains all admitted streams.
/// The caller supplies authenticated connections and polls this future on its data-plane runtime.
///
/// # Errors
/// Returns store or transport errors after joining admitted connections and upload cleanup.
pub async fn serve_cache<C: ContentStore, A: ActionStore, U: UploadSessionStore, G: RequestGate>(
    config: EngineConfig,
    stores: ControllerStores<C, A, U>,
    listening: gang_spi::Listening<G>,
    api: impl ApiService,
    ready: ControllerReady,
) -> Result<(), PortError> {
    config.validate().map_err(PortError::from)?;
    let transport = ListenerBudget::alone(
        &config.http2,
        Listener::Public,
        config.http2.max_connections,
        &global::meter("gang.http2"),
    )
    .map_err(EngineConfigError::from)
    .map_err(PortError::from)?;
    raise_open_file_limit(config.max_open_files);
    let budget = InflightBlobBudget::new(config.max_inflight_blob_bytes);
    let limit = config.http2.max_message_size.get().as_usize();
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
    let admission = Arc::new(CacheAdmission::new(&config, Arc::clone(&clock), &budget));
    let (routes, uploads) = shared_cache_routes(
        &stores,
        &budget.with_admission(&admission),
        &config,
        &clock,
        CacheAudience::Clients,
    );
    let capabilities = CapabilitiesService::new(CapabilitiesConfig {
        max_batch_total_size_bytes: config.http2.max_message_size,
        exec_enabled: false,
    })
    .into_server()
    .max_decoding_message_size(limit)
    .max_encoding_message_size(limit);
    let routes = ScopedRoutes {
        shared: limit_cache_routes(routes, admission)
            .merge(
                Routes::builder()
                    .routes()
                    .add_service(capabilities)
                    .into_axum_router(),
            )
            .fallback_service(api_service(api)),
        leader: Router::new(),
    };
    let handoff = HandOff::new();
    let (ended, mut endings) = mpsc::unbounded_channel();
    let serving = serve(
        listening,
        routes,
        &config.http2,
        transport,
        clock,
        ServeShutdown {
            ended,
            handoff: handoff.clone(),
            observations: None,
        },
    );
    tokio::pin!(serving);
    ready.signal();
    let result = tokio::select! {
        result = &mut serving => result,
        _ = endings.recv() => {
            handoff.begin();
            serving.await
        }
    };
    uploads.shutdown().await;
    stores.content.shutdown().await;
    result
}

fn build_controller_routes<
    C: ContentStore,
    A: ActionStore,
    U: UploadSessionStore,
    Api: ApiService,
>(
    config: &EngineConfig,
    spec: &EngineControllerSpec<'_, C, A, U>,
    handle: &ControllerHandle,
    handoff: &HandOff,
    data_plane: Option<tokio::runtime::Handle>,
    api: Api,
) -> (
    ScopedRoutes,
    ScopedRoutes,
    Vec<crate::reapi_bytestream::ByteStreamShutdown>,
) {
    let limit = config.http2.max_message_size.get().as_usize();
    let budget = InflightBlobBudget::new(config.max_inflight_blob_bytes);
    let capabilities_config = CapabilitiesConfig {
        max_batch_total_size_bytes: config.http2.max_message_size,
        exec_enabled: true,
    };

    let capabilities = CapabilitiesService::new(capabilities_config)
        .into_server()
        .max_decoding_message_size(limit)
        .max_encoding_message_size(limit);
    let mut bytestream_shutdowns = Vec::with_capacity(2);
    let public_cache = if config.role == gang_config::ServerRole::Scheduler {
        Router::new()
    } else {
        let admission = Arc::new(CacheAdmission::new(
            config,
            Arc::clone(&spec.clock),
            &budget,
        ));
        let (routes, shutdown) = shared_cache_routes(
            &spec.stores,
            &budget.with_admission(&admission),
            config,
            &spec.clock,
            CacheAudience::Clients,
        );
        bytestream_shutdowns.push(shutdown);
        limit_cache_routes(routes, admission)
    };
    let public_shared = public_cache
        .merge(
            Routes::builder()
                .routes()
                .add_service(capabilities)
                .into_axum_router(),
        )
        .layer(BuildObserverLayer::new(spec.observations.clone()))
        .fallback_service(api_service(api));

    let exec_svc = ExecutionService::new(
        handle.clone(),
        Arc::clone(&spec.stores.actions),
        inliner(&spec.stores, &budget, config, &spec.clock),
        ExecutionServiceConfig::default().with_service_domain(config.service_domain.clone()),
    )
    .with_handoff(handoff.clone());
    let ops_svc = exec_svc.operations_service();
    let public_leader = Routes::from(Router::new())
        .add_service(
            exec_svc
                .into_server()
                .max_decoding_message_size(limit)
                .max_encoding_message_size(limit),
        )
        .add_service(
            ops_svc
                .into_server()
                .max_decoding_message_size(limit)
                .max_encoding_message_size(limit),
        )
        .into_axum_router()
        .layer(BuildObserverLayer::new(spec.observations.clone()));

    let (worker_cache_routes, worker_bs_shutdown) = shared_cache_routes(
        &spec.stores,
        &budget,
        config,
        &spec.clock,
        CacheAudience::Workers,
    );
    bytestream_shutdowns.push(worker_bs_shutdown);
    let worker_routes = build_worker_routes(
        config,
        spec,
        handle,
        &budget,
        data_plane,
        worker_cache_routes,
    );

    (
        ScopedRoutes {
            shared: public_shared,
            leader: public_leader,
        },
        worker_routes,
        bytestream_shutdowns,
    )
}

fn build_worker_routes<C: ContentStore, A: ActionStore, U: UploadSessionStore>(
    config: &EngineConfig,
    spec: &EngineControllerSpec<'_, C, A, U>,
    handle: &ControllerHandle,
    budget: &InflightBlobBudget,
    data_plane: Option<tokio::runtime::Handle>,
    worker_cache_routes: Routes,
) -> ScopedRoutes {
    let limit = config.http2.max_message_size.get().as_usize();
    let store_small_limit = spec.stores.content.small_blob_limit();
    let max_message_bytes = config.http2.max_message_size.get().get();
    let tree_resolve_max = tree_resolve_limit(store_small_limit, max_message_bytes);
    let mut worker_tree = WorkerTreeService::new(
        Arc::clone(&spec.stores.content),
        budget.clone(),
        Arc::clone(&spec.clock),
        tree_resolve_max,
    );
    if let Some(data_plane) = data_plane {
        worker_tree = worker_tree.with_data_plane(data_plane);
    }
    let worker_tree = worker_tree
        .into_server()
        .max_decoding_message_size(limit)
        .max_encoding_message_size(limit);
    let worker_shared = worker_cache_routes
        .add_service(worker_tree)
        .into_axum_router()
        .layer(axum::middleware::from_fn(cache_limit::retain_payload));
    let worker_svc = WorkerGrpcService::with_clock(
        handle.clone(),
        WorkerServiceConfig::from_worker_timeout(NonZeroDuration::from(config.worker_timeout))
            .with_small_blob_max_bytes(relayable_blob_limit(store_small_limit, max_message_bytes))
            .with_tree_resolve_max_bytes(tree_resolve_max),
        Arc::clone(&spec.clock),
    )
    .into_server()
    .max_decoding_message_size(limit)
    .max_encoding_message_size(limit);
    let worker_leader = Routes::from(Router::new())
        .add_service(worker_svc)
        .into_axum_router();

    ScopedRoutes {
        shared: worker_shared,
        leader: worker_leader,
    }
}

/// The largest blob a worker may be told to read through this controller: one `BatchReadBlobs`
/// response carries the blob and its framing, and must fit this server's message limit and the
/// 4 MiB a gRPC client decodes by default, whatever the store keeps in memory.
fn relayable_blob_limit(store_limit: u64, max_message_size: u64) -> u64 {
    const FRAMING: u64 = 64 * 1024;
    const CLIENT_DECODE_LIMIT: u64 = 4 * 1024 * 1024;
    store_limit.min(
        max_message_size
            .min(CLIENT_DECODE_LIMIT)
            .saturating_sub(FRAMING),
    )
}

#[allow(clippy::too_many_arguments)]
async fn serve_controller<P: RequestGate, W: RequestGate>(
    config: &EngineConfig,
    data_plane: tokio::runtime::Handle,
    public: gang_spi::Listening<P>,
    worker: gang_spi::Listening<W>,
    public_routes: ScopedRoutes,
    worker_routes: ScopedRoutes,
    public_budget: ListenerBudget,
    worker_budget: ListenerBudget,
    clock: Arc<dyn Clock>,
    observations: ObservationSink,
    handle: &ControllerHandle,
    handoff: &HandOff,
) -> Result<(), PortError> {
    let (ended, mut endings) = mpsc::unbounded_channel();
    let shutdown = ServeShutdown {
        ended,
        handoff: handoff.clone(),
        observations: Some(observations),
    };
    let mut public_task = tokio::task::JoinSet::new();
    let public_tuning = config.http2.clone();
    let public_clock = Arc::clone(&clock);
    let public_shutdown = shutdown.clone();
    public_task.spawn_on(
        async move {
            serve(
                public,
                public_routes,
                &public_tuning,
                public_budget,
                public_clock,
                public_shutdown,
            )
            .await
        },
        &data_plane,
    );
    let serving = async {
        tokio::try_join!(
            async {
                public_task
                    .join_next()
                    .await
                    .ok_or_else(|| PortError::unavailable("public listener task disappeared"))?
                    .map_err(PortError::backend)?
            },
            serve(
                worker,
                worker_routes,
                &config.http2,
                worker_budget,
                clock,
                shutdown
            ),
        )?;
        Ok::<(), PortError>(())
    };
    tokio::pin!(serving);

    for _ in 0..2 {
        tokio::select! {
            result = &mut serving => return result,
            _ = endings.recv() => {}
        }
    }

    handoff.begin();
    let mut drain = ControllerDrain::default();
    loop {
        match handle.hand_off(handoff.public_complete(), &mut drain).await {
            Ok(()) if !drain.workers.is_empty() => {}
            Ok(()) | Err(_) => {
                handoff.release_workers();
                break;
            }
        }
        tokio::select! {
            result = &mut serving => return result,
            () = tokio::time::sleep(HANDOFF_DRAIN_POLL_INTERVAL) => {}
        }
    }
    serving.await
}

/// Adapts a [`gang_spi::ApiService`] into an infallible `axum` fallback service.
fn api_service<A: ApiService>(
    api: A,
) -> impl Service<Request<Body>, Response = Response<Body>, Error = Infallible, Future: Send>
+ Clone
+ Send
+ Sync
+ 'static {
    service_fn(move |request: Request<Body>| {
        let api = api.clone();
        async move {
            if request
                .headers()
                .get(http::header::CONTENT_TYPE)
                .is_some_and(|value| value.as_bytes().starts_with(b"application/grpc"))
            {
                return Ok::<_, Infallible>(
                    tonic::Status::unimplemented("service is not mounted on this node").into_http(),
                );
            }
            let (parts, body) = request.into_parts();
            let body: ApiRequestBody = body
                .map_err(|error| -> BoxedError { Box::new(error) })
                .boxed_unsync();
            let response = api.call(Request::from_parts(parts, body)).await;
            let (parts, body) = response.into_parts();
            Ok::<_, Infallible>(Response::from_parts(parts, Body::new(body)))
        }
    })
}

/// Safely raises the process open-file soft limit up to `limit` (clamped to the hard limit).
fn raise_open_file_limit(limit: OpenFileLimit) {
    let target = u64::try_from(limit.get()).unwrap_or(u64::MAX);
    let mut rlimit = rustix::process::getrlimit(rustix::process::Resource::Nofile);
    let current = rlimit.current.unwrap_or(0);
    if current >= target {
        return;
    }
    let capped = rlimit.maximum.map_or(target, |max| target.min(max));
    if capped > current {
        rlimit.current = Some(capped);
        if let Err(err) = rustix::process::setrlimit(rustix::process::Resource::Nofile, rlimit) {
            tracing::warn!(
                error = %err,
                current,
                target = capped,
                "cannot raise process open-file soft limit"
            );
        }
    }
}

fn build_dialer(
    tls: WorkerTls<'_>,
    handshake_timeout: NonZeroDuration,
) -> Result<Dialer, EngineError> {
    let (ca, certificate, private_key) = match tls {
        WorkerTls::Plain => return Ok(Dialer::new(None)),
        WorkerTls::ServerOnly { server_ca } => {
            (server_ca.map(read_certificate).transpose()?, None, None)
        }
        WorkerTls::Mutual(files) => (
            Some(read_certificate(files.server_ca)?),
            Some(read_certificate(files.certificate)?),
            Some(read_private_key(files.private_key)?),
        ),
    };
    let trust = ca.as_ref().map_or(ServerTrust::System, ServerTrust::Ca);
    let identity =
        certificate
            .as_ref()
            .zip(private_key.as_ref())
            .map(|(certificate, private_key)| ClientIdentity {
                certificate,
                private_key,
            });
    let connector = TlsConnector::try_new(&ConnectorSettings {
        trust,
        identity,
        handshake_timeout,
        clock: Arc::new(SystemClock::default()),
        alpn: Alpn::H2,
    })
    .map_err(EngineError::WorkerTls)?;
    Ok(Dialer::new(Some(connector)))
}

fn read_certificate(path: &Path) -> Result<CertificatePem, EngineError> {
    let text = std::fs::read_to_string(path).map_err(|source| EngineError::WorkerTlsFile {
        path: path.to_owned(),
        source,
    })?;
    CertificatePem::try_new(text).map_err(|source| EngineError::WorkerTlsPem {
        path: path.to_owned(),
        source,
    })
}

fn read_private_key(path: &Path) -> Result<PrivateKeyPem, EngineError> {
    let text = std::fs::read_to_string(path).map_err(|source| EngineError::WorkerTlsFile {
        path: path.to_owned(),
        source,
    })?;
    PrivateKeyPem::try_new(text).map_err(|source| EngineError::WorkerTlsPem {
        path: path.to_owned(),
        source,
    })
}

fn build_controller_endpoint(
    endpoint: &Url,
    has_tls: bool,
    connect_timeout: Duration,
    keepalive_interval: Duration,
) -> Result<Endpoint, EngineError> {
    let host = endpoint
        .host_str()
        .ok_or(EngineConfigError::EndpointHost("worker_endpoint"))?;
    let port = endpoint.port().unwrap_or(if has_tls { 443 } else { 80 });
    let authority = format!("{host}:{port}");
    let transport = Endpoint::from_shared(format!("http://{authority}"))
        .map_err(|err| EngineError::EndpointUri(err.to_string()))?;
    let transport = if has_tls {
        let origin = format!("https://{authority}")
            .parse()
            .map_err(|err: http::uri::InvalidUri| EngineError::EndpointUri(err.to_string()))?;
        transport.origin(origin)
    } else {
        transport
    };
    Ok(transport
        .connect_timeout(connect_timeout)
        .http2_keep_alive_interval(keepalive_interval)
        .keep_alive_timeout(WORKER_KEEPALIVE_TIMEOUT)
        .keep_alive_while_idle(true))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::future::{pending, ready};
    use std::sync::atomic::AtomicU64;

    use bytes::Bytes;
    use futures::{StreamExt as _, stream};
    use gang_cas::Compression;
    use gang_clock::SystemClock;
    use gang_config::{ActionsConfig, ScalingConfig, WholeSeconds, WorkerConfig};
    use gang_reapi::build::bazel::remote::execution::v2::action_cache_client::ActionCacheClient;
    use gang_reapi::build::bazel::remote::execution::v2::capabilities_client::CapabilitiesClient;
    use gang_reapi::build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient;
    use gang_reapi::build::bazel::remote::execution::v2::execution_client::ExecutionClient;
    use gang_reapi::build::bazel::remote::execution::v2::{
        Action, ActionResult, Command, ExecuteRequest, ExecuteResponse, GetActionResultRequest,
        GetCapabilitiesRequest, compressor, digest_function,
    };
    use gang_reapi::google::bytestream::WriteRequest;
    use gang_reapi::google::bytestream::byte_stream_client::ByteStreamClient;
    use gang_reapi::google::longrunning::operation;
    use gang_reapi::to_proto;
    use gang_spi::{
        Accepted, Admitted, ApiResponseBody, Authenticated, BlobStream, ByteRange, ClientTls,
        GateDecision, Listening, ObservationSink, Peer, RequestScope, StoreKind, full_body,
    };
    use gang_testkit::{ChildTest, MemoryActionStore, MemoryContentStore, TestResult};
    use gang_types::{
        Bytes as GangBytes, Digest, FleetActionPolicy, FleetCatalog, FleetName, FleetProperties,
        Identity, InstanceId, Isa, NonZeroBytes, NonZeroDuration, Principal, ProviderName,
        Resources, WorkerLifetime,
    };
    use hyper::StatusCode;
    use hyper::client::conn::http1;
    use hyper_util::rt::TokioIo;
    use prost::Message as _;
    use tempfile::TempDir;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    use super::*;
    use crate::worker::DEFAULT_WORKER_MAX_MESSAGE_SIZE;

    const ENGINE_ROUNDTRIP_CHILD: ChildTest =
        ChildTest::new("engine::tests::engine_roundtrip_child");

    #[ignore = "child test helper executing inside Engine roundtrip"]
    #[test]
    fn engine_roundtrip_child() -> Result<(), Box<dyn std::error::Error>> {
        let input = fs::read("input.txt")?;
        let mut output = b"processed:".to_vec();
        output.extend_from_slice(&input);
        fs::write("output.txt", &output)?;
        let path =
            std::env::var_os(gang_spi::SIDE_CHANNEL_FILE_ENV).ok_or("missing report path")?;
        let report =
            gang_spi::ActionReport::new(gang_spi::ReportedAction::ActionExited { code: 0 }, None);
        fs::write(path, report.encode()?)?;
        println!("engine-child-ok");
        ENGINE_ROUNDTRIP_CHILD.complete();
        Ok(())
    }

    fn run_gated<F>(future: F) -> TestResult
    where
        F: Future<Output = TestResult>,
    {
        let _spawn = gang_testkit::fork_gate::spawner();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        runtime.block_on(future)
    }

    fn worker_config_with_endpoint(endpoint: &str) -> TestResult<EngineConfig> {
        Ok(EngineConfig::for_worker(
            Some(endpoint.parse()?),
            &WorkerConfig::default(),
        ))
    }

    fn test_catalog() -> TestResult<(FleetCatalog, FleetProperties)> {
        let env = "host:test".parse()?;
        let props = FleetProperties::new(
            &FleetName::try_new("fleet-a")?,
            Isa::X86_64,
            &"none",
            &env,
            Resources {
                vcpus: 4,
                memory: GangBytes::gib(8),
                disk: GangBytes::gib(32),
            },
            &FleetActionPolicy::default(),
            [],
        );
        let catalog = FleetCatalog::try_new(vec![props.clone()])?;
        Ok((catalog, props))
    }

    #[derive(Clone)]
    struct AllowAllGate;

    impl RequestGate for AllowAllGate {
        fn admit(
            &self,
            _scope: RequestScope,
            _peer: &Peer,
            _parts: &mut http::request::Parts,
        ) -> impl Future<Output = Result<GateDecision, PortError>> + Send {
            let auth = Authenticated {
                identity: Arc::new(Identity::new(
                    ProviderName::try_new("test").expect("provider"),
                    Principal::try_new("tester").expect("principal"),
                )),
                valid_until: None,
            };
            ready(Ok(GateDecision::Admit(Admitted::Authenticated(auth))))
        }
    }

    #[derive(Clone)]
    struct FallbackApi;

    impl ApiService for FallbackApi {
        fn call(
            &self,
            request: Request<ApiRequestBody>,
        ) -> impl Future<Output = Response<ApiResponseBody>> + Send {
            let path = request.uri().path().to_owned();
            async move {
                if path == "/v1/ping" {
                    Response::new(full_body("pong"))
                } else {
                    let mut resp = Response::new(full_body("not found"));
                    *resp.status_mut() = StatusCode::NOT_FOUND;
                    resp
                }
            }
        }
    }

    #[derive(Debug)]
    struct UsageContentStore {
        inner: MemoryContentStore,
        used: AtomicU64,
        budget: u64,
        shutdown_count: AtomicU64,
        missing_barrier: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Semaphore>)>,
        read_barrier: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Semaphore>)>,
    }

    impl UsageContentStore {
        fn new(budget: u64) -> Self {
            Self {
                inner: MemoryContentStore::new(),
                used: AtomicU64::new(0),
                budget,
                shutdown_count: AtomicU64::new(0),
                missing_barrier: None,
                read_barrier: None,
            }
        }
    }

    impl ContentStore for UsageContentStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            if let Some((entered, release)) = &self.missing_barrier {
                entered.notify_one();
                release
                    .acquire()
                    .await
                    .map_err(PortError::backend)?
                    .forget();
            }
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            if let Some((entered, release)) = &self.read_barrier {
                entered.notify_one();
                release
                    .acquire()
                    .await
                    .map_err(PortError::backend)?
                    .forget();
            }
            self.inner.read(digest, range).await
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            let size = body.size;
            self.inner.write(digest, body).await?;
            self.used.fetch_add(size, Ordering::Relaxed);
            Ok(())
        }

        fn usage(&self) -> Option<EngineStore> {
            Some(EngineStore {
                store: StoreKind::Content,
                used: self.used.load(Ordering::Relaxed),
                budget: self.budget,
                evicted: 0,
            })
        }

        async fn shutdown(&self) {
            self.shutdown_count.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[derive(Debug)]
    struct UsageActionStore {
        inner: MemoryActionStore,
        used: AtomicU64,
        budget: u64,
    }

    impl UsageActionStore {
        fn new(budget: u64) -> Self {
            Self {
                inner: MemoryActionStore::new(),
                used: AtomicU64::new(0),
                budget,
            }
        }
    }

    impl ActionStore for UsageActionStore {
        async fn open(&self, action: Digest) -> Result<Option<gang_spi::ActionRead>, PortError> {
            self.inner.open(action).await
        }

        async fn put(&self, action: Digest, result: Bytes) -> Result<(), PortError> {
            let len = u64::try_from(result.len()).unwrap_or(u64::MAX);
            self.inner.put(action, result).await?;
            self.used.fetch_add(len, Ordering::Relaxed);
            Ok(())
        }

        fn usage(&self) -> Option<EngineStore> {
            Some(EngineStore {
                store: StoreKind::Action,
                used: self.used.load(Ordering::Relaxed),
                budget: self.budget,
                evicted: 0,
            })
        }
    }

    fn test_stores<C, A>(
        content: Arc<C>,
        actions: Arc<A>,
    ) -> ControllerStores<C, A, gang_testkit::MemoryUploadSessionStore> {
        ControllerStores {
            content,
            actions,
            uploads: Arc::new(gang_testkit::MemoryUploadSessionStore::default()),
        }
    }

    fn tcp_listening(
        listener: TcpListener,
        stop: oneshot::Receiver<()>,
    ) -> Listening<AllowAllGate> {
        let connections = stream::unfold(listener, |listener| async move {
            let (stream, _) = listener.accept().await.ok()?;
            Some((
                Accepted {
                    connection: Box::new(stream),
                    peer: Peer::default(),
                },
                listener,
            ))
        })
        .take_until(async move {
            let _ = stop.await;
        })
        .boxed();
        Listening {
            connections,
            gate: AllowAllGate,
        }
    }

    #[test]
    fn endpoints_and_try_new_validation() -> TestResult {
        let engine = Engine::try_new(worker_config_with_endpoint("grpc://127.0.0.1:9100")?)?;
        let expected: Url = "grpc://127.0.0.1:9100".parse()?;
        assert_eq!(engine.endpoints().worker, expected);

        assert!(matches!(
            Engine::try_new(EngineConfig::default()),
            Err(PortError::Config(_))
        ));

        let bad_scheme = EngineConfig {
            worker_endpoint: Some("http://127.0.0.1:9100".parse()?),
            ..EngineConfig::default()
        };
        assert!(matches!(
            Engine::try_new(bad_scheme),
            Err(PortError::Config(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn queries_and_control_are_unavailable_until_controller_serves() -> TestResult {
        let engine = Engine::try_new(worker_config_with_endpoint("grpc://127.0.0.1:9100")?)?;

        assert!(matches!(
            engine.learned_history_byte_limit(),
            Err(PortError::Unavailable(_))
        ));
        let mut changes = Vec::new();
        assert!(matches!(
            engine
                .learned_history_changes(Timestamp::from_unix_millis(1_000), &mut changes)
                .await,
            Err(PortError::Unavailable(_))
        ));
        assert!(matches!(
            engine
                .restore_learned_history(Timestamp::from_unix_millis(1_000), &[])
                .await,
            Err(PortError::Unavailable(_))
        ));

        let mut snapshot = SchedulerSnapshot::default();
        assert!(matches!(
            engine.snapshot(&mut snapshot).await,
            Err(PortError::Unavailable(_))
        ));

        let mut actions = ActionsView::default();
        assert!(matches!(
            engine
                .actions(
                    ListingLimits {
                        running: 4,
                        queued: 4,
                    },
                    &mut actions
                )
                .await,
            Err(PortError::Unavailable(_))
        ));

        let fleet = FleetName::try_new("fleet-a")?;
        let instance = InstanceId::try_new("i-0")?;
        assert!(matches!(
            engine.set_draining(&fleet, &instance, true).await,
            Err(PortError::Unavailable(_))
        ));
        assert!(matches!(
            engine
                .retain_drains(Tick::ORIGIN, Duration::from_secs(10), &[])
                .await,
            Err(PortError::Unavailable(_))
        ));

        let mut drain = ControllerDrain::default();
        assert!(matches!(
            engine.hand_off(&mut drain).await,
            Err(PortError::Unavailable(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn worker_run_validates_tls_scheme_and_pem_files() -> TestResult {
        let tmp = TempDir::new()?;
        let root = tmp.path();
        let (_, props) = test_catalog()?;
        // Each case opens its own worker on its own directories. The cases are about the TLS
        // configuration, not about reopening a cache directory, and a lock whose worker has just
        // been dropped can still be shared for an instant by a child another test forks at the
        // same moment (`gang_testkit::fork_gate`).
        let spec_for = |case: &str| build_roundtrip_worker_spec(&root.join(case), props.clone());
        let stores: WorkerStores<MemoryContentStore, MemoryActionStore> =
            WorkerStores::ViaController;

        // `grpc://` endpoint rejects TLS.
        let plain_engine = Engine::try_new(worker_config_with_endpoint("grpc://127.0.0.1:9100")?)?;
        let err = plain_engine
            .open_worker(&spec_for("plain-endpoint")?, None)
            .await?
            .run(
                stores.clone(),
                WorkerTls::ServerOnly { server_ca: None },
                pending(),
            )
            .await
            .err()
            .expect("scheme mismatch must fail");
        assert!(matches!(err, PortError::Config(_)));

        // `grpcs://` endpoint rejects Plain.
        let tls_engine = Engine::try_new(worker_config_with_endpoint("grpcs://127.0.0.1:9100")?)?;
        let err = tls_engine
            .open_worker(&spec_for("tls-endpoint")?, None)
            .await?
            .run(stores.clone(), WorkerTls::Plain, pending())
            .await
            .err()
            .expect("scheme mismatch must fail");
        assert!(matches!(err, PortError::Config(_)));

        // Missing TLS file returns PortError::Config.
        let missing_ca = root.join("missing-ca.pem");
        let err = tls_engine
            .open_worker(&spec_for("missing-ca")?, None)
            .await?
            .run(
                stores.clone(),
                WorkerTls::ServerOnly {
                    server_ca: Some(&missing_ca),
                },
                pending(),
            )
            .await
            .err()
            .expect("missing ca file must fail");
        assert!(matches!(err, PortError::Config(_)));

        // Malformed PEM file returns PortError::Config.
        let bad_pem = root.join("bad.pem");
        fs::write(&bad_pem, "not a pem")?;
        let err = tls_engine
            .open_worker(&spec_for("bad-pem")?, None)
            .await?
            .run(
                stores,
                WorkerTls::Mutual(ClientTls {
                    certificate: &bad_pem,
                    private_key: &bad_pem,
                    server_ca: &bad_pem,
                }),
                pending(),
            )
            .await
            .err()
            .expect("malformed pem must fail");
        assert!(matches!(err, PortError::Config(_)));

        // IPv6 grpcs endpoint builds connector cleanly without error.
        let ipv6_url: Url = "grpcs://[::1]:9100".parse()?;
        let connector = TlsSessionConnector::from_tls(
            &ipv6_url,
            WorkerTls::ServerOnly { server_ca: None },
            NonZeroDuration::from_secs(2),
            Duration::from_secs(10),
        )?;
        assert_eq!(connector.endpoint.uri().scheme_str(), Some("http"));
        assert_eq!(
            connector
                .endpoint
                .uri()
                .authority()
                .map(http::uri::Authority::as_str),
            Some("[::1]:9100")
        );
        Ok(())
    }

    #[tokio::test]
    async fn connection_limits_match_server_and_fleet_bounds() {
        let limits = compute_connection_limits(NonZeroUsize::MIN.saturating_add(6), 2);
        assert_eq!((limits.public.get(), limits.worker.get()), (7, 12));
        assert_eq!(
            compute_connection_limits(NonZeroUsize::MIN, 0).worker,
            NonZeroUsize::MIN
        );
        assert_eq!(
            compute_connection_limits(NonZeroUsize::MIN, u64::MAX)
                .worker
                .get(),
            usize::MAX
        );
    }

    #[test]
    fn transport_budgets_cover_worker_listener_connections_the_public_share_hides() -> TestResult {
        let http2 = Http2Config {
            transport_memory_budget: NonZeroBytes::new(GangBytes::new(
                u64::try_from(Http2Config::default().max_connections.get())?
                    * gang_config::MIN_RECEIVE_WINDOW,
            ))
            .ok_or("nonzero budget")?,
            ..Http2Config::default()
        };
        let config = EngineConfig {
            http2: http2.clone(),
            ..EngineConfig::default()
        };
        assert_eq!(config.validate(), Ok(()));
        let limits = compute_connection_limits(http2.max_connections, 100);
        assert!(matches!(
            transport_budgets(&http2, limits),
            Err(PortError::Config(_))
        ));
        Ok(())
    }

    #[test]
    fn terraform_transport_json_renders_the_constants() {
        let expected = format!(
            "{{\n  \"worker_connections_per_instance\": {},\n  \"minimum_window_bytes\": {}\n}}\n",
            WORKER_GENERATIONS * WORKER_CONNECTIONS,
            gang_config::MIN_RECEIVE_WINDOW,
        );
        assert_eq!(
            include_str!("../../../infra/terraform/modules/deployment/transport.json"),
            expected,
            "transport.json must render these constants"
        );
    }

    #[test]
    fn transport_budgets_fund_the_default_listeners_and_carry_their_limits() -> TestResult {
        let http2 = Http2Config::default();
        let limits = compute_connection_limits(http2.max_connections, 100);
        let (public, worker) = transport_budgets(&http2, limits)?;
        assert_eq!(public.max_connections(), limits.public);
        assert_eq!(worker.max_connections(), limits.worker);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_run_controller_is_rejected_and_drop_clears_live_state() -> TestResult {
        let engine = Arc::new(Engine::try_new(worker_config_with_endpoint(
            "grpc://127.0.0.1:9100",
        )?)?);
        let (catalog, _) = test_catalog()?;
        let (sink, _) =
            ObservationSink::channel(NonZeroUsize::new(8).ok_or("nonzero")?, NonZeroUsize::MIN);
        let content = Arc::new(MemoryContentStore::new());
        let actions = Arc::new(MemoryActionStore::new());
        let spec = EngineControllerSpec {
            actions: Arc::new(ActionsConfig::default()),
            scaling: Arc::new(ScalingConfig::default()),
            clock: Arc::new(SystemClock::new()),
            control_acquire_timeout: NonZeroDuration::from_secs(1),
            retirement_fence: None,
            worker_admission: None,
            stores: test_stores(content, actions),
            fleets: &catalog,
            max_workers: 4,
            dispatch_limits: &[],
            client_action_timeout: Duration::from_secs(30),
            attempt_budget: Duration::from_mins(2),
            observations: &sink,
        };

        let (ready, ready_rx) = ControllerReady::channel();
        let engine_clone = Arc::clone(&engine);
        let catalog_clone = catalog.clone();
        let sink_clone = sink.clone();
        let ctrl_task = tokio::spawn(async move {
            let local_spec = EngineControllerSpec {
                actions: Arc::new(ActionsConfig::default()),
                scaling: Arc::new(ScalingConfig::default()),
                clock: Arc::new(SystemClock::new()),
                control_acquire_timeout: NonZeroDuration::from_secs(1),
                retirement_fence: None,
                worker_admission: None,
                stores: ControllerStores {
                    uploads: Arc::new(gang_testkit::MemoryUploadSessionStore::default()),
                    content: Arc::new(MemoryContentStore::new()),
                    actions: Arc::new(MemoryActionStore::new()),
                },
                fleets: &catalog_clone,
                max_workers: 4,
                dispatch_limits: &[],
                client_action_timeout: Duration::from_secs(30),
                attempt_budget: Duration::from_mins(2),
                observations: &sink_clone,
            };
            let conns = ControllerConnections {
                public: Listening {
                    connections: stream::pending().boxed(),
                    gate: AllowAllGate,
                },
                worker: Listening {
                    connections: stream::pending().boxed(),
                    gate: AllowAllGate,
                },
                api: FallbackApi,
            };
            Engine::run_controller(&engine_clone, &local_spec, conns, ready).await
        });

        ready_rx.await?;
        assert!(engine.learned_history_byte_limit().is_ok());

        // Second concurrent run_controller must fail with PortError::Config and leave ready unsent.
        let (second_ready, second_ready_rx) = ControllerReady::channel();
        let second_conns = ControllerConnections {
            public: Listening {
                connections: stream::pending().boxed(),
                gate: AllowAllGate,
            },
            worker: Listening {
                connections: stream::pending().boxed(),
                gate: AllowAllGate,
            },
            api: FallbackApi,
        };
        let second = Engine::run_controller(&engine, &spec, second_conns, second_ready).await;
        assert!(matches!(second, Err(PortError::Config(_))));
        assert!(second_ready_rx.await.is_err());

        // Aborting/dropping the running controller clears live state cleanly.
        ctrl_task.abort();
        let _ = ctrl_task.await;
        let mut snap = SchedulerSnapshot::default();
        assert!(matches!(
            engine.snapshot(&mut snap).await,
            Err(PortError::Unavailable(_))
        ));
        Ok(())
    }

    async fn assert_fallback_api(public_addr: std::net::SocketAddr) -> TestResult {
        let stream = TcpStream::connect(public_addr).await?;
        let (mut sender, conn) = http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let http_resp = sender
            .send_request(
                http::Request::get("/v1/ping").body(http_body_util::Empty::<Bytes>::new())?,
            )
            .await?;
        assert_eq!(http_resp.status(), StatusCode::OK);
        let body = http_resp.into_body().collect().await?.to_bytes();
        assert_eq!(&body[..], b"pong");
        Ok(())
    }

    async fn assert_capabilities(channel: tonic::transport::Channel) -> TestResult {
        let mut caps_client = CapabilitiesClient::new(channel);
        let caps = caps_client
            .get_capabilities(GetCapabilitiesRequest {
                instance_name: String::new(),
            })
            .await?
            .into_inner();
        let cache_caps = caps.cache_capabilities.ok_or("missing cache caps")?;
        assert_eq!(
            cache_caps.digest_functions,
            vec![digest_function::Value::Sha256 as i32]
        );
        assert!(
            cache_caps
                .supported_compressors
                .contains(&(compressor::Value::Zstd as i32))
        );
        let exec_caps = caps
            .execution_capabilities
            .ok_or("missing execution caps")?;
        assert!(exec_caps.exec_enabled);
        let prio_range = exec_caps
            .execution_priority_capabilities
            .ok_or("missing priority caps")?
            .priorities;
        assert_eq!(prio_range[0].min_priority, i32::MIN);
        assert_eq!(prio_range[0].max_priority, i32::MAX);
        Ok(())
    }

    async fn seed_action_via_bytestream(channel: tonic::transport::Channel) -> TestResult<Digest> {
        let mut bs_client = ByteStreamClient::new(channel.clone());
        let input_bytes = Bytes::from_static(b"hello-engine");
        let input_digest = Digest::from_bytes(&input_bytes);
        upload_via_bytestream(&mut bs_client, input_digest, input_bytes).await?;

        let root_dir = gang_reapi::build::bazel::remote::execution::v2::Directory {
            files: vec![gang_reapi::build::bazel::remote::execution::v2::FileNode {
                name: "input.txt".to_owned(),
                digest: Some(to_proto(&input_digest)?),
                is_executable: false,
                node_properties: None,
            }],
            ..Default::default()
        };
        let dir_bytes = Bytes::from(root_dir.encode_to_vec());
        let dir_digest = Digest::from_bytes(&dir_bytes);
        upload_via_bytestream(&mut bs_client, dir_digest, dir_bytes).await?;

        let cmd = Command {
            arguments: ENGINE_ROUNDTRIP_CHILD
                .arguments()
                .into_iter()
                .map(str::to_owned)
                .collect(),
            output_paths: vec!["output.txt".to_owned()],
            ..Default::default()
        };
        let cmd_bytes = Bytes::from(cmd.encode_to_vec());
        let cmd_digest = Digest::from_bytes(&cmd_bytes);
        upload_via_bytestream(&mut bs_client, cmd_digest, cmd_bytes).await?;

        let action = Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&dir_digest)?),
            platform: Some(gang_reapi::build::bazel::remote::execution::v2::Platform {
                properties: vec![
                    gang_reapi::build::bazel::remote::execution::v2::platform::Property {
                        name: gang_types::property::ACTION_ENVIRONMENT.to_owned(),
                        value: "host:test".to_owned(),
                    },
                ],
            }),
            ..Default::default()
        };
        let action_bytes = Bytes::from(action.encode_to_vec());
        let action_digest = Digest::from_bytes(&action_bytes);
        upload_via_bytestream(&mut bs_client, action_digest, action_bytes).await?;

        let mut storage_client = ContentAddressableStorageClient::new(channel);
        let missing = storage_client
            .find_missing_blobs(
                gang_reapi::build::bazel::remote::execution::v2::FindMissingBlobsRequest {
                    instance_name: String::new(),
                    blob_digests: vec![to_proto(&action_digest)?, to_proto(&cmd_digest)?],
                    digest_function: digest_function::Value::Sha256 as i32,
                },
            )
            .await?
            .into_inner();
        assert!(missing.missing_blob_digests.is_empty());
        Ok(action_digest)
    }

    async fn execute_and_verify_action(
        channel: tonic::transport::Channel,
        cache_channel: tonic::transport::Channel,
        action_digest: Digest,
    ) -> TestResult {
        let mut exec_client = ExecutionClient::new(channel.clone());
        let metadata = gang_reapi::build::bazel::remote::execution::v2::RequestMetadata {
            tool_invocation_id: "inv-roundtrip".to_owned(),
            target_id: "//app:roundtrip".to_owned(),
            action_mnemonic: "Roundtrip".to_owned(),
            ..Default::default()
        };
        let mut request = tonic::Request::new(ExecuteRequest {
            instance_name: String::new(),
            skip_cache_lookup: false,
            action_digest: Some(to_proto(&action_digest)?),
            execution_policy: None,
            results_cache_policy: None,
            digest_function: digest_function::Value::Sha256 as i32,
            inline_stdout: true,
            inline_stderr: true,
            inline_output_files: vec!["output.txt".to_owned()],
        });
        request.metadata_mut().insert_bin(
            "build.bazel.remote.execution.v2.requestmetadata-bin",
            tonic::metadata::MetadataValue::from_bytes(&metadata.encode_to_vec()),
        );
        let mut op_stream = exec_client.execute(request).await?.into_inner();

        let mut completed_result: Option<ActionResult> = None;
        while let Some(op) = op_stream.message().await? {
            if op.done {
                let Some(operation::Result::Response(any)) = op.result else {
                    return Err("expected ExecuteResponse on done operation".into());
                };
                let exec_resp = ExecuteResponse::decode(any.value.as_slice())?;
                completed_result = exec_resp.result;
                break;
            }
        }
        let result = completed_result.ok_or("missing ActionResult")?;
        assert_eq!(result.exit_code, 0);
        let stdout_digest: Digest = gang_reapi::from_proto(
            result
                .stdout_digest
                .as_ref()
                .ok_or("missing stdout_digest")?,
        )?;
        let mut bs_client = ByteStreamClient::new(cache_channel.clone());
        let stdout_bytes = read_via_bytestream(&mut bs_client, stdout_digest).await?;
        let stdout_text = String::from_utf8(stdout_bytes)?;
        assert!(stdout_text.contains("engine-child-ok"), "{stdout_text}");
        assert_eq!(result.output_files.len(), 1);
        assert_eq!(result.output_files[0].path, "output.txt");
        let out_digest: Digest = gang_reapi::from_proto(
            result.output_files[0]
                .digest
                .as_ref()
                .ok_or("missing output file digest")?,
        )?;
        let out_bytes = read_via_bytestream(&mut bs_client, out_digest).await?;
        assert_eq!(out_bytes.as_slice(), b"processed:hello-engine");

        let mut ac_client = ActionCacheClient::new(cache_channel);
        let cached = ac_client
            .get_action_result(GetActionResultRequest {
                instance_name: String::new(),
                action_digest: Some(to_proto(&action_digest)?),
                inline_stdout: false,
                inline_stderr: false,
                inline_output_files: Vec::new(),
                digest_function: digest_function::Value::Sha256 as i32,
            })
            .await?
            .into_inner();
        assert_eq!(cached.exit_code, 0);
        Ok(())
    }

    async fn read_via_bytestream(
        client: &mut ByteStreamClient<tonic::transport::Channel>,
        digest: Digest,
    ) -> TestResult<Vec<u8>> {
        let mut stream = client
            .read(gang_reapi::google::bytestream::ReadRequest {
                resource_name: format!("blobs/{}/{}", digest.hex(), digest.size()),
                read_offset: 0,
                read_limit: 0,
            })
            .await?
            .into_inner();
        let mut data = Vec::new();
        while let Some(chunk) = stream.message().await? {
            data.extend_from_slice(&chunk.data);
        }
        Ok(data)
    }

    fn build_roundtrip_worker_spec(
        root: &Path,
        props: FleetProperties,
    ) -> TestResult<WorkerRuntimeSpec> {
        Ok(WorkerRuntimeSpec {
            actions: Arc::new(ActionsConfig::default()),
            dedicated_tasks: 0,
            worker: WorkerConfig {
                connect_timeout: WholeSeconds::from_units(2),
                graveyard_workers: NonZeroUsize::new(2).ok_or("nonzero")?,
                ..WorkerConfig::default()
            },
            memory_pool: None,
            instance: InstanceId::try_new("inst-d6")?,
            instance_type: gang_types::InstanceType::LOCAL,
            properties: props,
            lifetime: WorkerLifetime::LongLived,
            work_directory: root.join("work"),
            retirement_marker: None,
            evacuation: None,
            fast_cas_directory: root.join("cas"),
            fast_cas_budget: GangBytes::mib(32),
            input_trees: gang_config::InputTrees::Bind,
            admission_metrics: vfs_store::ResidentAdmissionMetrics::default(),
            trees_directory: None,
            entrypoint: std::env::current_exe()?,
            instance_name: String::new(),
            gang_version: env!("CARGO_PKG_VERSION").to_owned(),
            max_message_size: DEFAULT_WORKER_MAX_MESSAGE_SIZE,
            remote_compression: Compression::Identity,
        })
    }

    async fn handoff_and_verify_retained(
        controller_engine: &Engine,
        byte_limit_during_serve: NonZeroUsize,
        stop_worker_tx: oneshot::Sender<()>,
        worker_task: JoinHandle<Result<(), PortError>>,
        public_stop_tx: oneshot::Sender<()>,
        worker_stop_tx: oneshot::Sender<()>,
        controller_task: JoinHandle<Result<(), PortError>>,
    ) -> TestResult {
        let mut drain = ControllerDrain::default();
        loop {
            controller_engine.hand_off(&mut drain).await?;
            if drain.complete {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(drain.workers.is_empty());
        assert!(drain.complete);

        let _ = stop_worker_tx.send(());
        worker_task.await??;
        let _ = public_stop_tx.send(());
        let _ = worker_stop_tx.send(());
        controller_task.await??;

        assert_eq!(
            controller_engine.learned_history_byte_limit()?,
            byte_limit_during_serve
        );
        let now = SystemClock::new().wall();
        let mut changes = Vec::new();
        controller_engine
            .learned_history_changes(now, &mut changes)
            .await?;
        let history: Vec<LearnedHistory> = changes
            .into_iter()
            .filter_map(|change| match change {
                LearnedChange::Put(record) => Some(record),
                LearnedChange::Delete(_) => None,
            })
            .collect();
        assert!(
            !history.is_empty(),
            "retained learned history must survive controller exit"
        );
        controller_engine
            .restore_learned_history(now, &history)
            .await?;
        let mut snap_after = SchedulerSnapshot::default();
        assert!(matches!(
            controller_engine.snapshot(&mut snap_after).await,
            Err(PortError::Unavailable(_))
        ));
        Ok(())
    }

    #[test]
    fn full_controller_worker_reapi_roundtrip_and_post_drain_learned_history() -> TestResult {
        controller_roundtrip(gang_config::ServerRole::Combined)
    }

    #[test]
    fn scheduler_executes_with_workers_but_rejects_public_cache() -> TestResult {
        controller_roundtrip(gang_config::ServerRole::Scheduler)
    }

    fn controller_roundtrip(role: gang_config::ServerRole) -> TestResult {
        let data_plane = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let result = run_gated(run_controller_roundtrip(role, data_plane.handle().clone()));
        data_plane.shutdown_timeout(Duration::from_secs(1));
        result
    }

    async fn run_controller_roundtrip(
        role: gang_config::ServerRole,
        data_plane: tokio::runtime::Handle,
    ) -> TestResult {
        let tmp = TempDir::new()?;
        let root = tmp.path().canonicalize()?;
        let (catalog, props) = test_catalog()?;

        let public_listener = TcpListener::bind("127.0.0.1:0").await?;
        let public_addr = public_listener.local_addr()?;
        let worker_listener = TcpListener::bind("127.0.0.1:0").await?;
        let worker_addr = worker_listener.local_addr()?;
        let worker_endpoint: Url = format!("grpc://{worker_addr}").parse()?;

        let mut server_cfg = gang_testkit::STANDARD_GANG_TOML
            .parse::<gang_config::GangConfig<gang_testkit::OpaquePlugins>>()?
            .server;
        server_cfg.role = role;
        server_cfg.transport = gang_config::Transport::Plaintext;
        server_cfg.worker_timeout = WholeSeconds::from_units(10);
        server_cfg.http2.max_message_size = NonZeroBytes::mib(8);

        let controller_engine = Arc::new(
            Engine::try_new(EngineConfig::for_controller(
                worker_endpoint.clone(),
                &server_cfg,
                &gang_config::MetricsConfig::default(),
            ))?
            .with_data_plane(data_plane),
        );
        let content = Arc::new(UsageContentStore::new(64 * 1024 * 1024));
        let content_observer = Arc::clone(&content);
        let actions = Arc::new(UsageActionStore::new(16 * 1024 * 1024));
        let (public_stop_tx, public_stop_rx) = oneshot::channel::<()>();
        let (worker_stop_tx, worker_stop_rx) = oneshot::channel::<()>();
        let (ready, ready_rx) = ControllerReady::channel();
        let controller_task = spawn_roundtrip_controller(
            Arc::clone(&controller_engine),
            catalog,
            test_stores(content, actions),
            ControllerConnections {
                public: tcp_listening(public_listener, public_stop_rx),
                worker: tcp_listening(worker_listener, worker_stop_rx),
                api: FallbackApi,
            },
            ready,
        )?;

        ready_rx.await?;
        let byte_limit_during_serve = controller_engine.learned_history_byte_limit()?;
        assert_fallback_api(public_addr).await?;

        let public_channel = Endpoint::from_shared(format!("http://{public_addr}"))?
            .connect()
            .await?;
        assert_capabilities(public_channel.clone()).await?;
        if role == gang_config::ServerRole::Combined {
            assert_control_responsive(
                &controller_engine,
                &content_observer.inner,
                public_channel.clone(),
            )
            .await?;
        }
        let cache_channel = if role == gang_config::ServerRole::Scheduler {
            assert_cache_unimplemented(public_channel.clone()).await?;
            Endpoint::from_shared(format!("http://{worker_addr}"))?
                .connect()
                .await?
        } else {
            public_channel.clone()
        };
        let action_digest = seed_action_via_bytestream(cache_channel.clone()).await?;

        let (stop_worker_tx, worker_task) = spawn_roundtrip_worker(worker_endpoint, &root, props)?;
        execute_and_verify_action(public_channel.clone(), cache_channel.clone(), action_digest)
            .await?;
        drop(public_channel);
        drop(cache_channel);

        let mut snapshot = SchedulerSnapshot::default();
        controller_engine.snapshot(&mut snapshot).await?;
        assert_eq!(snapshot.completed, 1);
        assert_eq!(snapshot.workers.len(), 1);
        assert_eq!(snapshot.stores.len(), 2);
        assert!(snapshot.stores[0].used > 0);
        assert!(snapshot.stores[1].used > 0);

        handoff_and_verify_retained(
            &controller_engine,
            byte_limit_during_serve,
            stop_worker_tx,
            worker_task,
            public_stop_tx,
            worker_stop_tx,
            controller_task,
        )
        .await?;
        assert_eq!(content_observer.shutdown_count.load(Ordering::Acquire), 1);
        Ok(())
    }

    type TaskHandle = JoinHandle<Result<(), PortError>>;

    fn spawn_roundtrip_controller(
        controller_engine: Arc<Engine>,
        catalog: FleetCatalog,
        stores: ControllerStores<
            UsageContentStore,
            UsageActionStore,
            gang_testkit::MemoryUploadSessionStore,
        >,
        connections: ControllerConnections<AllowAllGate, AllowAllGate, FallbackApi>,
        ready: ControllerReady,
    ) -> TestResult<TaskHandle> {
        let (sink, observations) =
            ObservationSink::channel(NonZeroUsize::new(32).ok_or("nonzero")?, NonZeroUsize::MIN);
        Ok(tokio::spawn(async move {
            let spec = EngineControllerSpec {
                actions: Arc::new(ActionsConfig::default()),
                scaling: Arc::new(ScalingConfig::default()),
                clock: Arc::new(SystemClock::new()),
                control_acquire_timeout: NonZeroDuration::from_secs(2),
                retirement_fence: None,
                worker_admission: None,
                stores,
                fleets: &catalog,
                max_workers: 4,
                dispatch_limits: &[],
                client_action_timeout: Duration::from_secs(30),
                attempt_budget: Duration::from_mins(2),
                observations: &sink,
            };
            let result =
                Engine::run_controller(&controller_engine, &spec, connections, ready).await;
            drop(observations);
            result
        }))
    }

    fn spawn_roundtrip_worker(
        worker_endpoint: Url,
        root: &Path,
        props: FleetProperties,
    ) -> TestResult<(oneshot::Sender<()>, TaskHandle)> {
        let worker_engine = Engine::try_new(EngineConfig::for_worker(
            Some(worker_endpoint),
            &WorkerConfig::default(),
        ))?;
        let worker_spec = build_roundtrip_worker_spec(root, props)?;
        let (stop_worker_tx, stop_worker_rx) = oneshot::channel::<()>();
        let worker_task = tokio::spawn(async move {
            let worker = worker_engine.open_worker(&worker_spec, None).await?;
            let worker = worker
                .run(
                    WorkerStores::<MemoryContentStore, MemoryActionStore>::ViaController,
                    WorkerTls::Plain,
                    async move {
                        let _ = stop_worker_rx.await;
                    },
                )
                .await?;
            worker.close().await;
            Ok(())
        });
        Ok((stop_worker_tx, worker_task))
    }

    async fn assert_control_responsive(
        engine: &Arc<Engine>,
        store: &MemoryContentStore,
        channel: tonic::transport::Channel,
    ) -> TestResult {
        use gang_reapi::build::bazel::remote::execution::v2::FindMissingBlobsRequest;
        let (entered, entry) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let released = parking_lot::Mutex::new(released);
        store.fail_find_missing_with(move || {
            entered.send(()).expect("data-plane request observed");
            released
                .lock()
                .recv_timeout(Duration::from_secs(5))
                .expect("release blocked store");
            PortError::unavailable("injected data-plane stall")
        });
        let request = tokio::spawn(async move {
            ContentAddressableStorageClient::new(channel)
                .find_missing_blobs(FindMissingBlobsRequest {
                    blob_digests: vec![to_proto(&Digest::from_bytes(b"probe")).expect("digest")],
                    ..Default::default()
                })
                .await
        });
        entry.recv_timeout(Duration::from_secs(5))?;
        let (observed, observation) = std::sync::mpsc::sync_channel(1);
        let engine = Arc::clone(engine);
        let snapshot = tokio::spawn(async move {
            let result = engine.snapshot(&mut SchedulerSnapshot::default()).await;
            let _ = observed.send(result);
        });
        let responsive = observation.recv_timeout(Duration::from_millis(250));
        release.send(())?;
        snapshot.await?;
        assert_eq!(
            request.await?.expect_err("injected stall").code(),
            tonic::Code::Unavailable
        );
        store.clear_faults();
        responsive??;
        Ok(())
    }

    #[tokio::test]
    async fn held_public_cache_stream_does_not_starve_metadata() -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            use gang_reapi::build::bazel::remote::execution::v2::FindMissingBlobsRequest;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Semaphore::new(0));
            let mut content = UsageContentStore::new(1024);
            content.read_barrier = Some((Arc::clone(&entered), Arc::clone(&release)));
            let data = Bytes::from_static(b"held read");
            let digest = Digest::from_bytes(&data);
            content
                .write(digest, BlobStream::from_bytes(data.clone()))
                .await?;
            let stores = ControllerStores {
                content: Arc::new(content),
                actions: Arc::new(MemoryActionStore::new()),
                uploads: Arc::new(gang_testkit::MemoryUploadSessionStore::default()),
            };
            let (stop, stopped) = oneshot::channel();
            let (ready, readiness) = ControllerReady::channel();
            let serving = tokio::spawn(serve_cache(
                EngineConfig {
                    cache_admission: gang_config::CacheAdmissionConfig {
                        max_unary_rpcs: NonZeroUsize::MIN,
                        max_streaming_rpcs: NonZeroUsize::MIN,
                        ..gang_config::CacheAdmissionConfig::default()
                    },
                    ..EngineConfig::default()
                },
                stores,
                tcp_listening(listener, stopped),
                FallbackApi,
                ready,
            ));
            readiness.await?;
            let channel = Endpoint::from_shared(format!("http://{address}"))?
                .connect()
                .await?;
            let mut reader = ByteStreamClient::new(channel.clone());
            let reading = tokio::spawn(async move {
                read_via_bytestream(&mut reader, digest)
                    .await
                    .map_err(|error| error.to_string())
            });
            entered.notified().await;
            let metadata = ContentAddressableStorageClient::new(channel)
                .find_missing_blobs(FindMissingBlobsRequest {
                    blob_digests: vec![to_proto(&Digest::from_bytes(b"absent"))?],
                    ..Default::default()
                })
                .await;
            release.add_permits(1);
            assert_eq!(reading.await??, data.as_ref());
            let _ = stop.send(());
            serving.await??;
            assert_eq!(metadata?.into_inner().missing_blob_digests.len(), 1);
            Ok::<(), Box<dyn std::error::Error>>(())
        })
        .await?
    }

    #[tokio::test]
    async fn cache_rpc_limit_rejects_metadata_fanout_and_recovers_permits() -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            use gang_reapi::build::bazel::remote::execution::v2::FindMissingBlobsRequest;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Semaphore::new(0));
            let mut content = UsageContentStore::new(1024);
            content.missing_barrier = Some((Arc::clone(&entered), Arc::clone(&release)));
            let content = Arc::new(content);
            let stores = ControllerStores {
                content: Arc::clone(&content),
                actions: Arc::new(MemoryActionStore::new()),
                uploads: Arc::new(gang_testkit::MemoryUploadSessionStore::default()),
            };
            let (stop, stopped) = oneshot::channel();
            let (ready, readiness) = ControllerReady::channel();
            let serving = tokio::spawn(serve_cache(
                EngineConfig {
                    cache_admission: gang_config::CacheAdmissionConfig {
                        max_unary_rpcs: NonZeroUsize::MIN,
                        wait_timeout: gang_config::CacheAdmissionWait::from_units(50),
                        ..gang_config::CacheAdmissionConfig::default()
                    },
                    ..EngineConfig::default()
                },
                stores,
                tcp_listening(listener, stopped),
                FallbackApi,
                ready,
            ));
            readiness.await?;
            let channel = Endpoint::from_shared(format!("http://{address}"))?
                .connect()
                .await?;
            let request = FindMissingBlobsRequest {
                blob_digests: vec![to_proto(&Digest::from_bytes(b"absent"))?],
                ..Default::default()
            };
            let mut first = ContentAddressableStorageClient::new(channel.clone());
            let first_request = request.clone();
            let running =
                tokio::spawn(async move { first.find_missing_blobs(first_request).await });
            entered.notified().await;
            let mut next = ContentAddressableStorageClient::new(channel.clone());
            let refusal = next
                .find_missing_blobs(request.clone())
                .await
                .expect_err("saturated RPC budget");
            assert_eq!(refusal.code(), tonic::Code::ResourceExhausted);
            let rich = gang_reapi::google::rpc::Status::decode(refusal.details())?;
            assert_eq!(rich.details.len(), 1);
            let hint =
                gang_reapi::google::rpc::RetryInfo::decode(rich.details[0].value.as_slice())?;
            assert_eq!(
                hint.retry_delay,
                Some(prost_types::Duration {
                    seconds: 0,
                    nanos: 50_000_000
                })
            );
            release.add_permits(1);
            assert_eq!(running.await??.into_inner().missing_blob_digests.len(), 1);
            release.add_permits(1);
            assert_eq!(
                next.find_missing_blobs(request)
                    .await?
                    .into_inner()
                    .missing_blob_digests
                    .len(),
                1
            );
            let _ = stop.send(());
            serving.await??;
            assert_eq!(content.shutdown_count.load(Ordering::Acquire), 1);
            Ok::<(), Box<dyn std::error::Error>>(())
        })
        .await?
    }

    async fn assert_cache_unimplemented(channel: tonic::transport::Channel) -> TestResult {
        use gang_reapi::build::bazel::remote::execution::v2::FindMissingBlobsRequest;
        use gang_reapi::google::bytestream::ReadRequest;
        assert_eq!(
            ContentAddressableStorageClient::new(channel.clone())
                .find_missing_blobs(FindMissingBlobsRequest::default())
                .await
                .expect_err("scheduler CAS")
                .code(),
            tonic::Code::Unimplemented
        );
        assert_eq!(
            ActionCacheClient::new(channel.clone())
                .get_action_result(GetActionResultRequest::default())
                .await
                .expect_err("scheduler AC")
                .code(),
            tonic::Code::Unimplemented
        );
        assert_eq!(
            ByteStreamClient::new(channel)
                .read(ReadRequest::default())
                .await
                .expect_err("scheduler ByteStream")
                .code(),
            tonic::Code::Unimplemented
        );
        Ok(())
    }

    #[tokio::test]
    async fn stateless_cache_serves_all_cache_protocols_and_no_execution() -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let actions = Arc::new(MemoryActionStore::new());
            let stores = ControllerStores {
                content: Arc::new(MemoryContentStore::new()),
                actions: Arc::clone(&actions),
                uploads: Arc::new(gang_testkit::MemoryUploadSessionStore::default()),
            };
            let (stop, stopped) = oneshot::channel();
            let (ready, readiness) = ControllerReady::channel();
            let serving = tokio::spawn(serve_cache(
                EngineConfig::default(),
                stores,
                tcp_listening(listener, stopped),
                FallbackApi,
                ready,
            ));
            readiness.await?;
            let channel = Endpoint::from_shared(format!("http://{address}"))?
                .connect()
                .await?;
            let capabilities = CapabilitiesClient::new(channel.clone())
                .get_capabilities(GetCapabilitiesRequest::default())
                .await?
                .into_inner();
            assert!(capabilities.cache_capabilities.is_some());
            assert!(capabilities.execution_capabilities.is_none());
            let action = seed_action_via_bytestream(channel.clone()).await?;
            actions
                .put(
                    action,
                    Bytes::from(
                        ActionResult {
                            exit_code: 17,
                            ..Default::default()
                        }
                        .encode_to_vec(),
                    ),
                )
                .await?;
            assert_cache_batch_and_ac_roundtrip(channel.clone(), action).await?;
            let error = ExecutionClient::new(channel.clone())
                .execute(ExecuteRequest::default())
                .await
                .expect_err("cache proxy execution");
            assert_eq!(error.code(), tonic::Code::Unimplemented);
            drop(channel);
            let _ = stop.send(());
            serving.await??;
            Ok::<(), Box<dyn std::error::Error>>(())
        })
        .await?
    }

    async fn assert_cache_batch_and_ac_roundtrip(
        channel: tonic::transport::Channel,
        action: Digest,
    ) -> TestResult {
        use gang_reapi::build::bazel::remote::execution::v2::{
            BatchReadBlobsRequest, BatchUpdateBlobsRequest, UpdateActionResultRequest,
            batch_update_blobs_request,
        };
        let bytes = Bytes::from_static(b"cache batch roundtrip");
        let digest = to_proto(&Digest::from_bytes(&bytes))?;
        let mut cas = ContentAddressableStorageClient::new(channel.clone());
        let written = cas
            .batch_update_blobs(BatchUpdateBlobsRequest {
                requests: vec![batch_update_blobs_request::Request {
                    digest: Some(digest.clone()),
                    data: bytes.clone(),
                    compressor: 0,
                }],
                ..Default::default()
            })
            .await?
            .into_inner();
        assert_eq!(
            written.responses[0]
                .status
                .as_ref()
                .ok_or("write status")?
                .code,
            0
        );
        let read = cas
            .batch_read_blobs(BatchReadBlobsRequest {
                digests: vec![digest],
                ..Default::default()
            })
            .await?
            .into_inner();
        assert_eq!(read.responses[0].data, bytes);
        assert_eq!(
            read_via_bytestream(
                &mut ByteStreamClient::new(channel.clone()),
                Digest::from_bytes(&bytes)
            )
            .await?,
            bytes
        );
        let mut ac = ActionCacheClient::new(channel);
        let denied = ac
            .update_action_result(UpdateActionResultRequest {
                action_digest: Some(to_proto(&action)?),
                action_result: Some(ActionResult {
                    exit_code: 17,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .expect_err("clients cannot write results for pinned actions");
        assert_eq!(denied.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            ac.get_action_result(GetActionResultRequest {
                action_digest: Some(to_proto(&action)?),
                ..Default::default()
            })
            .await?
            .into_inner()
            .exit_code,
            17
        );
        Ok(())
    }

    async fn upload_via_bytestream(
        client: &mut ByteStreamClient<tonic::transport::Channel>,
        digest: Digest,
        data: Bytes,
    ) -> TestResult {
        let resource_name = format!(
            "uploads/test-upload/blobs/{}/{}",
            digest.hex(),
            digest.size()
        );
        let req = WriteRequest {
            resource_name,
            write_offset: 0,
            finish_write: true,
            data: data.clone(),
        };
        let resp = client.write(stream::once(ready(req))).await?.into_inner();
        assert_eq!(
            u64::try_from(resp.committed_size)?,
            u64::try_from(data.len())?
        );
        Ok(())
    }

    #[test]
    fn a_worker_is_never_told_to_relay_a_blob_no_message_can_carry() {
        const MIB: u64 = 1024 * 1024;
        assert_eq!(relayable_blob_limit(256 * 1024, 4 * MIB), 256 * 1024);
        assert_eq!(relayable_blob_limit(8 * MIB, 64 * MIB), 4 * MIB - 64 * 1024);
        assert_eq!(relayable_blob_limit(8 * MIB, 2 * MIB), 2 * MIB - 64 * 1024);
        assert_eq!(relayable_blob_limit(0, 4 * MIB), 0);
        assert_eq!(relayable_blob_limit(MIB, 0), 0);
    }
}
