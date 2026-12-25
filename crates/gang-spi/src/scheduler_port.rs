//! Scheduler: the embedded remote execution scheduler, its workers, and what it holds.

use crate::UploadSessionStore;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ::bytes::Bytes as BodyBytes;
use futures::{future::BoxFuture, stream::BoxStream};
use http_body_util::BodyExt;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::oneshot;

use gang_clock::{Clock, Tick, Timestamp};
use gang_types::{
    ActionEnvironment, ActionResources, BuildId, Bytes, Ec2InstanceArn, FleetCatalog, FleetName,
    FleetProperties, FleetSet, InstanceId, InstanceType, NonZeroDuration, OperationId,
    OperationName, Refusal, Resources, ScalingCause, SourceId, Url, WorkerId, WorkerLifetime,
};

use crate::{
    ActionMemoryPool, ActionStore, Authenticated, BoxedError, CompletionRates, ContentStore,
    FleetSupply, LeaseEpoch, ObservationSink, OperationAttribution, Peer, PortError, RecordKey,
    RecordVersion, WorkerEvacuation, port,
};

/// Whether a worker session negotiated irreversible retirement with the controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetirementSupport {
    /// The worker acknowledges a retirement directive, so the controller may retire it.
    Negotiated,
    /// The worker cannot acknowledge retirement, so a managed controller can never retire it.
    Unsupported,
}

/// Verifies provider membership and commits the new session before the engine admits work.
pub trait WorkerAdmission: Send + Sync {
    /// Returns the durable version of this session's admission. A session whose `retirement` is
    /// [`RetirementSupport::Unsupported`] is refused before any provider or lifecycle write.
    ///
    /// # Errors
    /// Returns a provider, fencing, or lifecycle rejection, or a retirement refusal.
    fn admit<'a>(
        &'a self,
        fleet: &'a FleetName,
        instance: &'a InstanceId,
        identity: Option<&'a Ec2InstanceArn>,
        retirement: RetirementSupport,
    ) -> BoxFuture<'a, Result<RecordVersion, PortError>>;
}

/// A worker session's authorization for the provisioner to remove that exact member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRetirementApproval {
    /// The instance authenticated on the worker stream, including account and region.
    pub instance: Ec2InstanceArn,
    /// The provider-observed incarnation echoed by the worker.
    pub incarnation: Timestamp,
    /// The lease epoch under which the approval was obtained.
    pub epoch: LeaseEpoch,
    /// The exact durable admission version of the approved session.
    pub session_version: RecordVersion,
    /// Provider evacuation signal reported on that same authenticated stream.
    pub evacuation: Option<crate::WorkerEvacuation>,
}

/// The remote execution scheduler Gang scales workers for. The scheduler runs inside the `gang`
/// process: `gang server` runs the controller and `gang worker` runs a worker, each through the
/// future a method returns.
#[port]
pub trait SchedulerPort: Send + Sync {
    /// A process-lifetime worker opened by [`Self::open_worker`] that holds local caches and
    /// locks across session generations.
    type Worker: SchedulerWorker;

    /// Looks up live or retained attribution by the parent operation's UUID.
    ///
    /// # Errors
    /// Returns a port error if the serving controller cannot answer.
    async fn operation_attribution(
        &self,
        id: OperationId,
    ) -> Result<Option<OperationAttribution>, PortError>;

    /// Upper bound on the encoded body of one learned history from this scheduler.
    /// Available from controller readiness through drain.
    ///
    /// # Errors
    /// Returns a port error if the scheduler cannot determine the bound.
    fn learned_history_byte_limit(&self) -> Result<std::num::NonZeroUsize, PortError>;

    /// Reuses `into` for the current live learned histories, oldest first.
    ///
    /// # Errors
    /// Returns a port error when the scheduler cannot provide its learned state.
    async fn learned_history(
        &self,
        now: Timestamp,
        into: &mut Vec<LearnedHistory>,
    ) -> Result<(), PortError>;

    /// Clears `into`, then fills it with every change to the learned histories since the
    /// previous call or restore, and forgets them: each key at most once, carrying its latest
    /// state. The caller owns the changes from then on and must keep any it could not persist.
    ///
    /// # Errors
    /// Returns a port error when the scheduler cannot provide its learned state.
    async fn learned_history_changes(
        &self,
        now: Timestamp,
        into: &mut Vec<LearnedChange>,
    ) -> Result<(), PortError>;

    /// Replaces learned state with compatible live records in supplied recency order.
    ///
    /// # Errors
    /// Returns a port error if the scheduler cannot restore its learned state.
    async fn restore_learned_history(
        &self,
        now: Timestamp,
        records: &[LearnedHistory],
    ) -> Result<(), PortError>;

    /// Overwrites `into` with the connected workers and the queued actions. A worker Gang does
    /// not manage is left out. Workers have unique ids and are sorted by `WorkerId` ascending.
    /// The buffers of `into` are reused. On `Err`, `into` is unspecified; callers skip the pass.
    ///
    /// # Errors
    ///
    /// [`PortError::Unavailable`] while the controller is not serving or acquisition times out;
    /// [`PortError`] when the scheduler cannot be queried.
    async fn snapshot(&self, into: &mut SchedulerSnapshot) -> Result<(), PortError>;

    /// Overwrites `into` with the actions the scheduler holds: the executing ones, ordered by
    /// operation, and the pending ones, highest priority first, then oldest. Each list is cut
    /// to `limits`; the `truncated_*` counts of `into` say how many entries were left out. The
    /// buffers of `into` are reused. On `Err`, `into` is unspecified.
    ///
    /// # Errors
    ///
    /// [`PortError::Unavailable`] while the controller is not serving; [`PortError`] when the
    /// scheduler cannot be queried.
    async fn actions(&self, limits: ListingLimits, into: &mut ActionsView)
    -> Result<(), PortError>;

    /// Stops (`true`) or resumes (`false`) assignments to every current and future connection
    /// of the physical instance. A valid intent succeeds even with no current connection.
    ///
    /// # Errors
    ///
    /// [`PortError::Unavailable`] while the controller is not serving or acquisition times out.
    /// [`PortError::Rejected`] when the worker cannot resume assignments because it is retiring.
    /// An acquisition timeout occurs before any control mutation starts. A backend error may
    /// occur when a connected worker could not be updated; a failed update retains the intent.
    async fn set_draining(
        &self,
        fleet: &FleetName,
        instance: &InstanceId,
        draining: bool,
    ) -> Result<(), PortError>;

    /// Permanently drains an instance for replacement, including future connections. The first
    /// reason applied to an instance is the one its cordon keeps.
    ///
    /// # Errors
    /// Returns a port error if the intent cannot be applied.
    async fn replace_instance(
        &self,
        fleet: &FleetName,
        instance: &InstanceId,
        reason: ReplacementReason,
    ) -> Result<(), PortError>;

    /// Cordons the old instance and activates the observed standby atomically.
    ///
    /// # Errors
    /// Returns a port error if the standby is no longer ready or the swap cannot be applied.
    async fn swap_instance(
        &self,
        fleet: &FleetName,
        instance: &InstanceId,
        standby: &WorkerId,
    ) -> Result<(), PortError> {
        let _ = (fleet, instance, standby);
        Err(PortError::Unsupported {
            operation: "swap rollout worker",
        })
    }

    /// Requests or checks retirement of a specific observed worker generation. A pending or
    /// unauthorized session returns `None`; it does not authorize removal from the fleet.
    ///
    /// # Errors
    /// Returns an error if the scheduler is unavailable.
    async fn retire_worker(
        &self,
        worker: &WorkerId,
        incarnation: Timestamp,
    ) -> Result<Option<WorkerRetirementApproval>, PortError> {
        let _ = (worker, incarnation);
        Ok(None)
    }

    /// Retains physical intents seen in a complete provider census, allowing `grace` of absence.
    ///
    /// `now` uses the injected server clock. Reappearance resets the absence interval. Each
    /// supply includes every lifecycle and configuration generation. The implementation scans
    /// the complete borrowed census synchronously.
    ///
    /// # Errors
    ///
    /// [`PortError::Unavailable`] while the controller is not serving or acquisition times out.
    /// An acquisition timeout occurs before any control mutation starts.
    async fn retain_drains(
        &self,
        now: Tick,
        grace: Duration,
        live: &[(&FleetName, &FleetSupply)],
    ) -> Result<(), PortError>;

    /// The URL the controller's worker listener is dialed on.
    fn endpoints(&self) -> ControllerEndpoints;

    /// Builds one original controller engine and serves the supplied connections. Public
    /// connections carry client services and `api` over HTTP/1.1 or HTTP/2; worker connections
    /// carry worker services over HTTP/2. Each request passes its listener's gate with its
    /// service scope. Listening, TLS, and authentication belong to the caller.
    /// It sends `ready` once the controller is built and before it serves the first connection;
    /// a run that fails before that drops `ready` unsent.
    ///
    /// [`SchedulerPort::hand_off`] freezes new dispatch and worker admission while the original
    /// engine retains admitted work and listeners continue to refuse new public requests. The
    /// caller drains admitted work within the SIGTERM stop budget before ending the supplied
    /// streams and shutting down the final transport. Dropping the returned future closes its
    /// remaining connections at once.
    ///
    /// # Errors
    ///
    /// [`PortError::Config`] when the inputs cannot form a valid controller;
    /// [`PortError`] when a store cannot be started or the controller fails.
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
    ) -> Result<(), PortError>;

    /// Freezes dispatch and worker admission, initiates public GOAWAY, and refreshes the
    /// workers and completion state of the original controller's drain.
    ///
    /// Repeated calls reuse the supplied buffers and report actual remaining work.
    ///
    /// # Errors
    /// Returns an error if the controller cannot start or observe its drain.
    async fn hand_off(&self, into: &mut ControllerDrain) -> Result<(), PortError>;

    /// Opens one process-lifetime worker on the local scratch volume described by `spec`.
    ///
    /// Takes the exclusive lock on `spec.fast_cas_directory` once for the lifetime of the
    /// returned [`Self::Worker`] (adopting `fast_cas_lock` when the caller already acquired it
    /// before preparing the scratch layout), sweeps pre-existing crash leftovers under
    /// `spec.work_directory` once, and initializes the process-scoped local caches, graveyard,
    /// scratch ledger, and durable retirement state. A second live holder of
    /// `spec.fast_cas_directory` is refused at once with [`PortError::Rejected`]
    /// ([`crate::Rejection::CacheDirectoryLocked`]) without touching `<work>`, `.graveyard`, or
    /// `<trees>`.
    ///
    /// # Errors
    ///
    /// [`PortError::Config`] when `spec` cannot form a valid worker or `fast_cas_lock` names a
    /// different path than `spec.fast_cas_directory`;
    /// [`PortError::Rejected`] with [`crate::Rejection::CacheDirectoryLocked`] when another live
    /// worker holds the cache directory lock; [`PortError`] when local storage or host limits
    /// cannot be prepared.
    async fn open_worker(
        &self,
        spec: &WorkerSpec,
        fast_cas_lock: Option<gang_os::DirectoryLock>,
    ) -> Result<Self::Worker, PortError>;
}

/// A process-lifetime worker opened by [`SchedulerPort::open_worker`].
///
/// # Generation-boundary invariant
///
/// - **Process-scoped state** (owned by `Self` across generations): only committed,
///   content-addressed, or ledger-owned state — the exclusive local CAS directory lock and
///   resident blob store, immutable input tree and directory caches, the graveyard pool, the
///   scratch ledger, lazy-mount helper broker, and durable retirement marker. The startup work
///   sweep runs only in [`SchedulerPort::open_worker`] (after acquiring the exclusive lock) for
///   crash leftovers; it is never a per-generation reset.
/// - **Generation-scoped state** (created in [`Self::run`] and dropped before it returns):
///   everything tied to a controller session or execution attempt — the TLS connector and
///   controller channel, the generation's slow-store wiring, resource sampling and telemetry,
///   admission watch state, active kill latches, and attempt tasks.
/// - **Boundary drainage**: before [`Self::run`] returns `Ok(self)` on a clean generation end,
///   every running attempt is stopped and drained, in-flight slow CAS fetches are cancelled and
///   verified transfers drained, detached tree builds for drained attempts finish or are
///   cancelled and cleaned, and queued graveyard work finishes.
/// - **Failure split (wrong states unrepresentable)**: [`Self::run`] consumes `self` by value.
///   A clean generation end (`stop` completing or a [`WorkerLifetime::SingleUse`] worker
///   finishing its action, with process-scoped state intact) hands `self` back as `Ok(self)` so
///   the caller can run the next generation with rotated credentials or call [`Self::close`].
///   Any fatal session failure or error indicating that process-scoped state may be corrupt
///   (such as cgroup cleanup exhaustion, stuck VFS helpers, or durable retirement write failure)
///   shuts down and drops `self` before returning `Err(PortError)`, making it unrepresentable at
///   compile time for an unsafe or failed worker to reach a subsequent [`Self::run`].
pub trait SchedulerWorker: Sized + Send + 'static {
    /// Connects to the controller's worker listener using `tls` and runs one session generation
    /// until `stop` completes, a [`WorkerLifetime::SingleUse`] worker finishes its action and
    /// uploads its result, or a fatal error occurs.
    ///
    /// `tls` is how the worker secures its connection to the worker endpoint of
    /// [`SchedulerPort::endpoints`]: [`WorkerTls::scheme`] must be that endpoint's URL scheme.
    ///
    /// [`WorkerStores::Direct`] stores remain caller-owned across generations: neither
    /// [`Self::run`] nor [`Self::close`] shuts them down, so the caller must invoke
    /// [`ContentStore::shutdown`] once after the worker finishes or fails.
    ///
    /// # Errors
    ///
    /// [`PortError::Config`] when `tls` cannot form a valid connector (including a scheme
    /// mismatch); [`PortError::Backend`] when the controller refuses the worker's certificate as
    /// revoked or process-scoped cleanup/retirement fails; [`PortError::Unavailable`] when a
    /// lazy-mount helper remains stuck past its reap deadline. On any `Err`, `self` has already
    /// been shut down and dropped.
    fn run<C: ContentStore, Ac: ActionStore>(
        self,
        stores: WorkerStores<C, Ac>,
        tls: WorkerTls<'_>,
        stop: impl Future<Output = ()> + Send,
    ) -> impl Future<Output = Result<Self, PortError>> + Send;

    /// Shuts down process-scoped caches, drains pending CAS and graveyard work, and releases the
    /// cache directory lock.
    fn close(self) -> impl Future<Output = ()> + Send;
}

/// A physical worker retaining attempts dispatched by the old controller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainingWorker {
    /// The worker's fleet.
    pub fleet: FleetName,
    /// The worker's physical instance.
    pub instance: InstanceId,
    /// Latest deadline of its still-owned attempts.
    pub deadline: Timestamp,
}

/// Reusable snapshot of the original controller's handover.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ControllerDrain {
    /// Workers still retaining controller-origin attempts, unique and sorted by
    /// `(fleet, instance)` in ascending order.
    pub workers: Vec<DrainingWorker>,
    /// All owned attempts and pre-handoff public response streams have finished.
    pub complete: bool,
}

/// How one learned history differs from its persisted record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LearnedChange {
    /// The record now holds this history.
    Put(LearnedHistory),
    /// The history is gone: evicted, expired or dropped. Its record should be too.
    Delete(RecordKey),
}

/// One versioned learned history and its original expiration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LearnedHistory {
    /// Resource or duration history key.
    pub key: RecordKey,
    /// Opaque engine-versioned payload.
    pub body: Vec<u8>,
    /// The original expiration, never extended by persistence.
    pub expires_at: Timestamp,
}

/// The usable physical capacity one instance type of one fleet last advertised.
///
/// Only observations are reported: a configured type without a row is unobserved and is sized
/// like the observed declared types, or by the configured estimate when none is observed
/// (`gang_types::InstanceCapacities`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedCapacity {
    /// Index in the configured fleet catalog, matching queued demand candidates.
    pub fleet: usize,
    /// The instance type its workers reported; `None` for workers that report none.
    pub instance_type: Option<Arc<InstanceType>>,
    /// The type's last observed usable CPU, memory and disk.
    pub capacity: Resources,
}

/// What the scheduler holds at one moment.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SchedulerSnapshot {
    /// Actions that reached a terminal result on a worker since the controller started. Monotonic.
    pub completed: u64,
    /// Completion cells, unique and sorted by `(source, preferred_fleet)`.
    pub source_rates: Vec<CompletionRates>,
    /// Rate-row read time, sampled under the rate mutex before any listing awaits.
    pub source_rates_at: Tick,
    /// Controller-owned physical intents only, unique and sorted by `(fleet, instance)`.
    pub cordons: Vec<InstanceCordon>,
    /// The last capacity each observed instance type advertised, sorted by `(fleet,
    /// instance_type)`. Observations of declared types outlive their workers; other rows are
    /// reported only while a connected worker reports them. This buffer is reused across
    /// snapshots.
    pub observed_capacity: Vec<ObservedCapacity>,
    /// The connected workers, with unique ids sorted by `WorkerId` ascending.
    pub workers: Vec<WorkerState>,
    /// The queued actions, highest priority first, then oldest.
    pub queued: Vec<QueuedDemand>,
    /// Executing actions, referring to workers by their index in `workers`.
    pub executing: Vec<ExecutingDemand>,
    /// Engine-bounded stores and their cumulative eviction counters.
    pub stores: Vec<EngineStore>,
}

/// Why a physical instance is permanently cordoned for replacement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplacementReason {
    /// The instance runs an obsolete launch generation that a rollout replaces.
    Rollout,
    /// The provider announced a Spot interruption of the instance.
    SpotInterruption,
    /// The worker reported that its retirement had started.
    Retirement,
    /// A speculative fill missed its cleanup deadline.
    BackfillFence,
}

impl From<WorkerEvacuation> for ReplacementReason {
    fn from(evacuation: WorkerEvacuation) -> Self {
        match evacuation {
            WorkerEvacuation::SpotInterruption => Self::SpotInterruption,
        }
    }
}

impl From<ReplacementReason> for ScalingCause {
    fn from(reason: ReplacementReason) -> Self {
        match reason {
            ReplacementReason::Rollout => Self::VersionSkew,
            ReplacementReason::SpotInterruption => Self::SpotInterruption,
            ReplacementReason::Retirement => Self::Retirement,
            ReplacementReason::BackfillFence => Self::BackfillFence,
        }
    }
}

/// One controller-owned cordon, shared across all connections of a physical instance.
#[derive(Debug, PartialEq, Eq)]
pub struct InstanceCordon {
    /// Fleet's catalog index, matching completion-rate rows.
    pub fleet: usize,
    /// Immutable physical instance identity.
    pub instance: Arc<InstanceId>,
    /// Why this cordon permanently replaces its instance, or `None` for an ordinary drain.
    pub replacing: Option<ReplacementReason>,
}

impl Clone for InstanceCordon {
    fn clone(&self) -> Self {
        Self {
            fleet: self.fleet,
            instance: Arc::clone(&self.instance),
            replacing: self.replacing,
        }
    }

    fn clone_from(&mut self, source: &Self) {
        self.fleet = source.fleet;
        self.instance.clone_from(&source.instance);
        self.replacing = source.replacing;
    }
}

/// A bounded engine store's usage and cumulative evictions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EngineStore {
    /// The store's role.
    pub store: StoreKind,
    /// Bytes currently held.
    pub used: u64,
    /// Eviction budget in bytes.
    pub budget: u64,
    /// Bytes evicted since the engine started.
    pub evicted: u64,
}

/// The role of an engine-bounded store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StoreKind {
    /// The content-addressed store.
    #[default]
    Content,
    /// The action cache.
    Action,
}

/// Measurements from one worker's fast and slow stores.
///
/// Counters cover the lifetime of the worker's stores, and reset when those stores restart.
/// Reads count requests that return data, including partial reads that fail, plus successful
/// empty reads. Bytes are actual transferred bytes; direct filesystem materializations report
/// the blob's logical bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkerCacheStats {
    /// Counted reads from the local fast store.
    pub local_read_requests: u64,
    /// Bytes transferred by reads from the local fast store.
    pub local_read_bytes: u64,
    /// Counted reads from the slow store, which may be remote or controller-backed.
    pub slow_read_requests: u64,
    /// Bytes transferred by reads from the slow store.
    pub slow_read_bytes: u64,
    /// Evicted entries reported by the native fast-store eviction map; replacements are excluded.
    pub evictions: u64,
    /// Evicted bytes reported by the native fast-store eviction map; replacements are excluded.
    pub evicted_bytes: u64,
    /// Current size in bytes of the fast store.
    pub size_bytes: u64,
    /// Fast store eviction budget in bytes.
    pub budget_bytes: u64,
}

/// Placement diagnostics for a worker.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WorkerPlacement {
    /// Connected and eligible to take a dispatch slot when one becomes free.
    pub standby: bool,
    /// Whether the current session has unexpired certificate proof of its instance identity.
    pub instance_bound: Option<bool>,
    /// When the verified role-only certificate expires, if the session lacks instance identity.
    pub role_only_expires: Option<Timestamp>,
    /// Capacity held for an operation.
    pub headroom: Option<HeadroomHold>,
    /// CPU admission observations by tier.
    pub cpu_admission: Option<WorkerCpuAdmission>,
}

/// Capacity held for an operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadroomHold {
    /// Operation holding capacity.
    pub operation: OperationName,
    /// Priority tier of the operation.
    pub tier: HeadroomTier,
    /// Time since the hold began.
    pub age: Duration,
}

/// Priority tier of a headroom hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadroomTier {
    /// Gate work.
    Gate,
    /// Interactive work.
    Interactive,
    /// Background work.
    Background,
}

/// CPU admission observations for each tier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerCpuAdmission {
    /// Gate tier signal.
    pub gate: CpuAdmissionSignal,
    /// Interactive tier signal.
    pub interactive: CpuAdmissionSignal,
    /// Background tier signal.
    pub background: CpuAdmissionSignal,
}

/// CPU pressure observed for a tier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CpuAdmissionSignal {
    /// Observed CPU consumption in millicores.
    pub observed_millicores: u64,
    /// CPU pressure stall percentage, when available.
    pub cpu_psi_percent: Option<u32>,
    /// Whether CPU admission is saturated.
    pub saturated: bool,
}

/// A connected worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerState {
    /// The scheduler's id for the worker; it starts with the id of the instance that hosts it.
    pub id: WorkerId,
    /// The fleet the worker registered.
    pub fleet: FleetName,
    /// The action environment actually served, if the worker reported a valid identity.
    pub environment: Option<ActionEnvironment>,
    /// Whether the registered Gang package version matches this controller.
    pub current_build: bool,
    /// Actions it is running.
    pub running_actions: u32,
    /// Effective concurrent action ceiling; zero means none, `None` means unlimited.
    pub max_inflight_actions: Option<u32>,
    /// Worker resource capacity from the scheduler ledger, absent when unavailable or malformed.
    pub capacity: Option<ActionResources>,
    /// Resources currently reserved in the scheduler ledger, absent when unavailable or malformed.
    pub reserved: Option<ActionResources>,
    /// Store measurements, absent when the worker does not report them.
    pub cache: Option<WorkerCacheStats>,
    /// Whether the scheduler has stopped assigning it new actions.
    pub draining: bool,
    /// Whether the scheduler has paused the worker. Not the same as draining, which a drain
    /// request sets.
    pub paused: bool,
    /// Placement diagnostics reported by the scheduler.
    pub placement: WorkerPlacement,
    /// When the worker last spoke to the scheduler.
    pub last_seen: Timestamp,
}

/// An action waiting for a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedDemand {
    /// Authenticated first-creator source, or unattributed legacy work.
    pub source: Option<SourceId>,
    /// The fleets that accept the action, as indices into [`ControllerSpec::fleets`], in
    /// preference order; empty when none accepts it.
    pub candidates: FleetSet,
    /// The resources the action requests, each dimension zero when the action does not request it.
    pub resources: ActionResources,
    /// When it was queued.
    pub queued_since: Timestamp,
    /// Scheduling priority; higher runs first.
    pub priority: i32,
    /// Learned mean slot time, or `None` when no history is available.
    pub expected: Option<Duration>,
    /// The worker rootfs identity the request pins. Only workers reporting exactly it can run
    /// the action, so supply counts only those workers.
    pub environment: ActionEnvironment,
}

/// An action executing on a connected worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutingDemand {
    /// Authenticated first-creator source, or unattributed legacy work.
    pub source: Option<SourceId>,
    /// Accepting fleets in preference order; the first is preferred, not the actual worker's fleet.
    pub candidates: FleetSet,
    /// Action reservations, independent of the worker's fleet.
    pub resources: ActionResources,
    /// Index into the snapshot's workers, sorted by worker ID.
    pub worker: usize,
    /// When execution started.
    pub started: Timestamp,
    /// Learned mean slot time, or `None` when no history is available.
    pub expected: Option<Duration>,
}

/// Limits on how many actions [`SchedulerPort::actions`] returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListingLimits {
    /// The most executing actions to return.
    pub running: usize,
    /// The most pending actions to return.
    pub queued: usize,
}

/// The actions the scheduler holds, as [`SchedulerPort::actions`] reports them.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ActionsView {
    /// The running actions, ordered by operation: every action on a worker until the worker
    /// reports it completed, including one whose process exited and whose outputs are uploading.
    pub running: Vec<RunningActionView>,
    /// The queued actions, highest priority first, then oldest.
    pub queued: Vec<QueuedActionView>,
    /// The running actions left out by [`ListingLimits::running`].
    pub truncated_running: u64,
    /// The queued actions left out by [`ListingLimits::queued`].
    pub truncated_queued: u64,
    /// What every build with a client stream attached waits on, in build order. It counts all
    /// the scheduler holds, whatever the limits left out of the lists above.
    pub waiting: Vec<BuildWaiting>,
}

/// The builds' counts of a sample, as far as they stand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitingCounts<'a> {
    /// The builds that wait, in build order.
    pub rows: &'a [BuildWaiting],
    /// A build without a row that was last active at or before this time waits on nothing: the
    /// scheduler keeps an action for the time a client has to come back, and the build did not
    /// in that time. Without a time, such a build may still have streams that the sample cannot
    /// see, and nothing is said about it.
    pub idle_before: Option<Timestamp>,
}

/// The actions one build has a client stream attached to: its own and those it joined.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuildWaiting {
    /// The build.
    pub build: BuildId,
    /// The queued actions the build waits on.
    pub queued: u32,
    /// The running actions the build waits on, including one uploading its outputs.
    pub running: u32,
}

/// The part of an action that a running and a queued action share.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionInfo {
    /// The operation name the scheduler assigned.
    pub op: String,
    /// The action digest, `<hash>/<size>`.
    pub digest: String,
    /// The Bazel request target; empty when the request carries none.
    pub target: String,
    /// The Bazel request mnemonic; empty when the request carries none.
    pub mnemonic: String,
    /// Scheduling priority; higher runs first.
    pub priority: i32,
    /// The build the action's first submitter belongs to; `None` when unattributable.
    pub build: Option<BuildId>,
    /// Resources reserved by the scheduler, including zero-valued dimensions.
    pub reservation: ActionResources,
    /// Pre-fit learned reservation when CPU or memory exceeded the fitted reservation.
    pub learned_reservation: Option<ActionResources>,
}

/// A running action reported by the scheduler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningActionView {
    /// The metadata the action shares with a queued action.
    pub info: ActionInfo,
    /// The worker executing the action.
    pub worker: WorkerId,
    /// When the worker started the action.
    pub started: Timestamp,
}

/// Why an action remains pending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingReason {
    /// No worker fits the action.
    NoFittingWorker,
    /// Capacity is held for another operation.
    HeldBy {
        /// Operation holding capacity.
        operation: OperationName,
    },
    /// The tier has no admission credit.
    NoTierCredit,
    /// CPU admission is saturated.
    CpuSaturation,
    /// Disk capacity prevents placement.
    Disk,
    /// The action is beyond the scan limit.
    BeyondScanLimit,
}

/// An action waiting for a worker, with the metadata [`SchedulerPort::actions`] reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedActionView {
    /// The metadata the action shares with a running action.
    pub info: ActionInfo,
    /// When it was queued.
    pub queued_since: Timestamp,
    /// The fleets that accept the action; empty when none accepts it.
    pub candidates: FleetSet,
    /// Why no fleet accepts the action; set exactly when `candidates` is empty.
    pub refusal: Option<Refusal>,
    /// Why the action remains pending, when reported.
    pub pending_reason: Option<PendingReason>,
}

/// A byte stream the controller serves one HTTP/2 connection on: an accepted socket, a TLS
/// stream, or an in-memory pipe.
pub trait Connection: AsyncRead + AsyncWrite + Send + Unpin + 'static {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin + 'static> Connection for T {}

/// One boxed [`Connection`].
pub type BoxedConnection = Box<dyn Connection>;

/// An accepted connection and what the transport verified about it.
pub struct Accepted {
    /// The connection to serve.
    pub connection: BoxedConnection,
    /// What the transport verified about the connection, such as the client certificate.
    pub peer: Peer,
}

/// What a gate learned about the caller of a request it admits: the one answer to whether, and
/// as whom, the caller authenticated. A connection whose request was admitted
/// [`Admitted::Authenticated`] has earned its place among the listener's connections, and the
/// services behind the gate act for that caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Admitted {
    /// The caller proved who it is.
    Authenticated(Authenticated),
    /// The caller is anonymous, as an open path of the public listener admits it.
    Anonymous,
}

/// The service plane a request needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestScope {
    /// Public requests and worker registration require active leadership.
    Controller,
    /// Worker store operations needed by a previously leading draining controller.
    WorkerStore,
}

/// The gate's decision before a request reaches a service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateDecision {
    /// The request may proceed with the given caller identity.
    Admit(Admitted),
    /// Controller-scoped work is unavailable on this host.
    NotLeading,
}

/// Response extension marking a leadership refusal made before handler dispatch.
///
/// This is in-process transport metadata, not an HTTP header or wire error reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaderUnavailable;

/// The authentication gate of a listener. The controller applies it to every request before any
/// service sees it, so the scheduler stays free of TLS, tokens and revocation.
pub trait RequestGate: Clone + Send + Sync + 'static {
    /// Decides whether a request in `scope` may proceed, and as whom. The gate may add values
    /// to `parts.extensions` for the services behind it. An admitted request carries
    /// [`Admitted::Authenticated`] when its caller proved who it is, and
    /// [`Admitted::Anonymous`] otherwise. [`GateDecision::NotLeading`] refuses leader work
    /// before dispatch.
    ///
    /// # Errors
    ///
    /// [`PortError::Rejected`] with [`Rejection::InvalidProof`](crate::Rejection::InvalidProof)
    /// when the caller is not authenticated, with
    /// [`Rejection::PolicyDenied`](crate::Rejection::PolicyDenied) when it is not allowed, with
    /// [`Rejection::PrincipalRevoked`](crate::Rejection::PrincipalRevoked) when the caller's
    /// principal is revoked;
    /// [`PortError::Unavailable`] when a dependency of the gate is down.
    fn admit(
        &self,
        scope: RequestScope,
        peer: &Peer,
        parts: &mut http::request::Parts,
    ) -> impl Future<Output = Result<GateDecision, PortError>> + Send;
}

/// The request body of an [`ApiService`].
pub type ApiRequestBody = http_body_util::combinators::UnsyncBoxBody<BodyBytes, BoxedError>;

/// The response body of an [`ApiService`]: boxed so an answer can be a stream.
pub type ApiResponseBody = http_body_util::combinators::UnsyncBoxBody<BodyBytes, BoxedError>;

/// A complete in-memory body.
#[must_use]
pub fn full_body(bytes: impl Into<BodyBytes>) -> ApiResponseBody {
    http_body_util::Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

/// The Gang API (`/v1/*`) that the controller serves beside its own services, for every request
/// no controller service handles. It runs after the listener's gate and finds the caller's
/// identity in the request extensions.
pub trait ApiService: Clone + Send + Sync + 'static {
    /// Answers one request.
    fn call(
        &self,
        request: http::Request<ApiRequestBody>,
    ) -> impl Future<Output = http::Response<ApiResponseBody>> + Send;
}

/// One listener's connections and the gate applied to its requests.
pub struct Listening<G> {
    /// The connections the caller accepted. A stream ending means no more connections.
    pub connections: BoxStream<'static, Accepted>,
    /// The gate every request on these connections passes.
    pub gate: G,
}

/// What the controller serves: the public listener, which carries all client services and the
/// Gang API, and the private worker listener. Their gates may differ.
pub struct ControllerConnections<P, W, A> {
    /// The public listener: Bazel and `gang` clients. Requests no client service handles go to
    /// `api`.
    pub public: Listening<P>,
    /// The worker listener: workers.
    pub worker: Listening<W>,
    /// The Gang API.
    pub api: A,
}

/// The signal [`SchedulerPort::run_controller`] sends once its controller is built and about to
/// serve, so every startup check of the controller has passed. Dropped unsent, it tells the
/// waiter that the controller never became ready.
#[derive(Debug)]
pub struct ControllerReady(oneshot::Sender<()>);

impl ControllerReady {
    /// A signal and the receiver that resolves once the signal is sent, or fails once it is
    /// dropped unsent.
    #[must_use]
    pub fn channel() -> (Self, oneshot::Receiver<()>) {
        let (sender, receiver) = oneshot::channel();
        (Self(sender), receiver)
    }

    /// Tells the waiter that the controller is ready.
    pub fn signal(self) {
        // A waiter that has gone needs no signal.
        let _ = self.0.send(());
    }
}

/// How a worker secures its connection to the controller's worker listener.
#[derive(Debug, Clone, Copy)]
pub enum WorkerTls<'a> {
    /// No TLS: the worker endpoint's scheme is `grpc`.
    Plain,
    /// TLS that authenticates the server only; the worker presents no certificate.
    ServerOnly {
        /// The CA that the controller's certificate must chain to; `None` trusts the system
        /// roots, as for a TLS-terminating proxy with a public certificate.
        server_ca: Option<&'a Path>,
    },
    /// Mutual TLS: the worker also presents its own certificate.
    Mutual(ClientTls<'a>),
}

impl WorkerTls<'_> {
    /// The URL scheme of a worker endpoint reached this way: `grpc` for [`WorkerTls::Plain`],
    /// `grpcs` otherwise.
    #[must_use]
    pub const fn scheme(&self) -> &'static str {
        match self {
            Self::Plain => "grpc",
            Self::ServerOnly { .. } | Self::Mutual(_) => "grpcs",
        }
    }
}

/// The certificate material a worker presents on a mutual TLS connection to the controller.
#[derive(Debug, Clone, Copy)]
pub struct ClientTls<'a> {
    /// The worker's certificate chain.
    pub certificate: &'a Path,
    /// The worker's private key.
    pub private_key: &'a Path,
    /// The CA that the controller's certificate must chain to.
    pub server_ca: &'a Path,
}

/// Typed content and action stores passed to [`SchedulerPort::run_controller`].
#[derive(Debug)]
pub struct ControllerStores<C, A, U> {
    /// Content-addressed blob store.
    pub content: Arc<C>,
    /// Action-result cache store.
    pub actions: Arc<A>,
    /// Shared resumable-upload staging, independent of this controller's lifetime.
    pub uploads: Arc<U>,
}

impl<C, A, U> Clone for ControllerStores<C, A, U> {
    fn clone(&self) -> Self {
        Self {
            content: Arc::clone(&self.content),
            actions: Arc::clone(&self.actions),
            uploads: Arc::clone(&self.uploads),
        }
    }
}

/// Slow-store wiring passed to [`SchedulerWorker::run`].
#[derive(Debug)]
pub enum WorkerStores<C, A> {
    /// Worker connects directly to shared content and action stores (for example S3).
    Direct {
        /// Slow content-addressed blob store.
        content: Arc<C>,
        /// Action-result cache store.
        actions: Arc<A>,
    },
    /// Worker accesses CAS and `ActionCache` through the controller's worker listener.
    ViaController,
}

impl<C, A> Clone for WorkerStores<C, A> {
    fn clone(&self) -> Self {
        match self {
            Self::Direct { content, actions } => Self::Direct {
                content: Arc::clone(content),
                actions: Arc::clone(actions),
            },
            Self::ViaController => Self::ViaController,
        }
    }
}

/// Inputs of the controller.
#[derive(Clone)]
pub struct ControllerSpec<'a> {
    /// Shared action scheduling and enforcement policy.
    pub actions: Arc<gang_config::ActionsConfig>,
    /// Shared rate estimation and scaling policy.
    pub scaling: Arc<gang_config::ScalingConfig>,
    /// The server's existing clock, shared with completion producers and reconciliation.
    pub clock: Arc<dyn Clock>,
    /// Bound on control lock acquisition and read preparation, derived from the server's poll
    /// cadence. Once a control mutation begins it is not timed out or cancelled by this bound.
    pub control_acquire_timeout: NonZeroDuration,
    /// Shared validity and epoch for worker retirement, when this engine is part of a lease term.
    pub retirement_fence: Option<crate::Fence>,
    /// The worker admission gate of a provider-managed fleet.
    pub worker_admission: Option<Arc<dyn WorkerAdmission>>,
    /// Every fleet's properties in preference order: what the scheduler declares and how
    /// queued actions are matched.
    pub fleets: &'a FleetCatalog,
    /// Maximum dispatchable instances per fleet, in catalog order.
    pub dispatch_limits: &'a [u32],
    /// The most workers the fleets run at once, one per instance: the sum of their
    /// `max_instances`.
    pub max_workers: u64,
    /// The timeout the controller applies to client actions.
    pub client_action_timeout: Duration,
    /// Maximum elapsed time for one attempt, including input and output transfers.
    pub attempt_budget: Duration,
    /// Where the controller's observers send what builds do.
    pub observations: &'a ObservationSink,
}

impl std::fmt::Debug for ControllerSpec<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ControllerSpec")
            .field("actions", &self.actions)
            .field("scaling", &self.scaling)
            .field("control_acquire_timeout", &self.control_acquire_timeout)
            .field("fleets", &self.fleets)
            .field("max_workers", &self.max_workers)
            .field("client_action_timeout", &self.client_action_timeout)
            .field("attempt_budget", &self.attempt_budget)
            .field("observations", &self.observations)
            .finish_non_exhaustive()
    }
}

/// The dialable URL of the controller's worker listener, with its host name, as the plugin's
/// configuration names it (`worker_endpoint`). Workers dial it. `gang-mtls` takes the host name
/// for the worker server certificate's subject alternative name from it. The caller listens
/// where it leads and secures the connections it hands to the controller; a `grpcs` scheme says
/// the listener uses TLS. The public endpoint that clients dial is the caller's own setting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControllerEndpoints {
    /// The URL that workers dial.
    pub worker: Url,
}

/// How a worker reaches the controller's cache stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreAccess {
    /// The workers open the store themselves, as with an object store that every node can reach.
    Direct,
    /// Only the controller can open the store, as with a local directory; workers reach it
    /// through the controller's worker listener.
    ViaController,
}

/// Inputs of one worker.
#[derive(Debug, Clone)]
pub struct WorkerSpec {
    /// Shared action scheduling and enforcement policy.
    pub actions: Arc<gang_config::ActionsConfig>,
    /// How input trees are staged.
    pub input_trees: gang_config::InputTrees,
    /// The worker's action cgroup pool, if supported.
    pub memory_pool: Option<ActionMemoryPool>,
    /// The instance the worker runs on; the plugin names the worker with
    /// [`InstanceId::worker_name`].
    pub instance: InstanceId,
    /// The provider instance type of `instance`, which the worker registers.
    pub instance_type: InstanceType,
    /// The properties the worker registers: its fleet's.
    pub properties: FleetProperties,
    /// Whether the worker serves one action or remains available for more.
    pub lifetime: WorkerLifetime,
    /// Where actions are built: one directory per worker. The worker empties it at start.
    pub work_directory: PathBuf,
    /// Durable retirement marker outside attempt workspaces; absent for workers without retirement.
    pub retirement_marker: Option<PathBuf>,
    /// Latest provider evacuation signal, shared across local connection generations.
    pub evacuation: Option<tokio::sync::watch::Receiver<Option<crate::WorkerEvacuation>>>,
    /// The worker-local fast content-addressable cache directory, under the mounted scratch
    /// volume; one per worker.
    pub fast_cas_directory: PathBuf,
    /// The most the fast cache may hold before it evicts; derived from the scratch volume's
    /// capacity.
    pub fast_cas_budget: Bytes,
    /// Optional immutable input tree cache directory under the scratch volume; active iff `Some`.
    pub trees_directory: Option<PathBuf>,
    /// The `gang-exec` link to the `gang` binary, which runs as the worker's action
    /// entrypoint (`gang exec`). The sandbox file `gang exec` reads is its sibling
    /// (`gang_config::SandboxFile::beside`); the directory is the worker's, never writable by
    /// actions.
    pub entrypoint: PathBuf,
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use http_body_util::BodyExt;

    use super::{BoxedError, InstanceCordon, ReplacementReason, full_body};

    #[test]
    fn instance_cordon_clone_from_shares_the_immutable_identity() -> Result<(), BoxedError> {
        let source = InstanceCordon {
            fleet: 3,
            instance: std::sync::Arc::new(gang_types::InstanceId::try_new("instance-a")?),
            replacing: Some(ReplacementReason::Retirement),
        };
        let mut target = InstanceCordon {
            fleet: 1,
            instance: std::sync::Arc::new(gang_types::InstanceId::try_new("instance-b")?),
            replacing: None,
        };
        target.clone_from(&source);
        assert_eq!(target, source);
        assert!(std::sync::Arc::ptr_eq(&target.instance, &source.instance));
        let cloned = source.clone();
        assert_eq!(cloned, source);
        assert!(std::sync::Arc::ptr_eq(&cloned.instance, &source.instance));
        Ok(())
    }

    #[test]
    fn full_body_collects_to_its_bytes() -> Result<(), BoxedError> {
        let mut future = pin!(full_body("answer").collect());
        let mut task_context = Context::from_waker(Waker::noop());
        let Poll::Ready(collected) = future.as_mut().poll(&mut task_context) else {
            return Err("a full body is ready on its first poll".into());
        };
        assert_eq!(collected?.to_bytes(), "answer");
        Ok(())
    }
}
