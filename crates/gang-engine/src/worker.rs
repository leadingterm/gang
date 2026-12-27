//! Inherent native worker runtime (`§6.2`–`§6.5`).
//!
//! Composes process-lifetime state ([`DiskCas`], optional [`TreeCache`], [`DirectoryCache`],
//! [`Graveyard`], [`ScratchLedger`], optional lazy-mount broker, and durable [`WorkerRetirement`])
//! into [`Worker`], and runs per-generation controller sessions ([`Tiered`], [`WorkerSampler`],
//! [`run_session`], and attempt tasks) ready for `SchedulerPort::open_worker` and
//! `SchedulerWorker::run`.

use std::collections::HashMap;
use std::ffi::OsString;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use gang_cas::{
    AttemptReservation, Compression, DiskCas, ReadStats, Relay, RelayResult, RemoteCas,
    RemoteCasConfig, ScratchLedger, Tiered, TreeCache, TreeCacheConfig, TreeResolveResult,
};
use gang_clock::Tick;
use gang_clock::{Clock, Timestamp};
use gang_config::ActionsConfig;
use gang_config::WorkerConfig;
use gang_os::PathIo;
use gang_reapi::from_proto;
use gang_reapi::google::rpc as rpc_proto;
use gang_reapi::leadingterm::gang::worker::v1 as proto;
use gang_spi::EngineStore;
use gang_spi::{
    ActionMemoryPool, ActionRead, ActionStore, BlobStream, ByteRange, ContentStore, PortError,
    Rejection, WorkerStores,
};
use gang_types::{
    AttemptId, CpuWeight, Digest, FleetProperties, InstanceId, InstanceType, WorkerId,
    WorkerLifetime, property,
};
use gang_types::{NonZeroBytes, NonZeroDuration};
use opentelemetry::KeyValue;
use opentelemetry::metrics::Meter;
use parking_lot::Mutex;
use tokio::sync::{Notify, mpsc};
use tokio::task::{JoinHandle, JoinSet};
use tonic::transport::Channel;
use vfs_store::{BlockingScope, ResidentAdmissionMetrics};

use crate::reapi_cas::port_error_to_rpc_status;
#[cfg(target_os = "linux")]
use crate::vfs_broker::{LeaseFailure, LeaseTransfers};
#[cfg(target_os = "linux")]
use crate::vfs_capacity::LeaseSlots;
use crate::worker_graveyard::{Graveyard, GraveyardError, sweep_work_root};
use crate::worker_retirement::WorkerRetirement;
use crate::worker_runner::{
    DEFAULT_MAX_OUTPUT_BYTES, ReadOnlyBind, RunOutcome, RunSpec, RunnerError, SideChannelInputs,
    declared_output_paths, run_attempt, start_orphan_reaper,
};
use crate::worker_sampling::{
    GraveyardPending, KillTrigger, KillWaiter, SamplingConfig, SamplingRegistry, SystemProbe,
    WorkerSampler, kill_channel,
};
use crate::worker_service::CapacityFailure;
use crate::worker_session::{
    ConnectError, ConnectedChannel, SessionConfig, SessionConnector, SessionError, SessionEvent,
    SessionOutbound, TelemetrySource, run_session,
};
use crate::worker_staging::{
    DirectoryCache, RecentRoots, RemoteTreeSource, StageConfig, StagedAttempt, StagingError,
    stage_attempt_in_worker,
};
use crate::worker_upload::{
    CapturedOutput as UploadCapturedOutput, ExecutionTiming, UploadConfig, UploadError,
    UploadInput, UploadOutcome, upload_outputs_with_scope,
};

/// Default maximum `gRPC` frame size for worker session messages (16 `MiB`).
pub const DEFAULT_WORKER_MAX_MESSAGE_SIZE: NonZeroBytes = NonZeroBytes::mib(16);

/// Runtime inputs describing one native worker (`§6.2`–`§6.5`).
#[derive(Debug, Clone)]
pub struct WorkerRuntimeSpec {
    /// Shared action scheduling and enforcement policy.
    pub actions: Arc<ActionsConfig>,
    /// How input trees are staged.
    pub input_trees: gang_config::InputTrees,
    /// Worker-local tuning (concurrency, batch limits, cache budgets, graveyard pool size).
    pub worker: WorkerConfig,
    /// Dedicated threads started by the worker host outside the runtime.
    pub dedicated_tasks: usize,
    /// Action memory pool `cgroup`, when kernel limits are active.
    pub memory_pool: Option<ActionMemoryPool>,
    /// Physical instance hosting this worker.
    pub instance: InstanceId,
    /// Provider machine type of `instance`, registered with the controller.
    pub instance_type: InstanceType,
    /// Admitted fleet properties registered with the controller.
    pub properties: FleetProperties,
    /// Long-lived or single-use worker lifetime.
    pub lifetime: WorkerLifetime,
    /// Scratch directory for attempt workspaces (`<work>`), emptied at start and stop.
    pub work_directory: PathBuf,
    /// Durable worker-owned marker written before acknowledging retirement.
    pub retirement_marker: Option<PathBuf>,
    /// Local provider request to evacuate the worker instance.
    pub evacuation: Option<tokio::sync::watch::Receiver<Option<gang_spi::WorkerEvacuation>>>,
    /// Local fast CAS directory (`<scratch>/cas`).
    pub fast_cas_directory: PathBuf,
    /// Eviction budget in bytes for [`DiskCas`].
    pub fast_cas_budget: gang_types::Bytes,
    /// Admission counters shared by successive generations of this worker process.
    pub admission_metrics: ResidentAdmissionMetrics,
    /// Optional immutable input tree cache directory; active iff `Some`.
    pub trees_directory: Option<PathBuf>,
    /// Absolute path to the action entrypoint (`gang-exec`).
    pub entrypoint: PathBuf,
    /// REAPI `instance_name` sent on controller CAS, `ActionCache`, and `GetTree` requests.
    pub instance_name: String,
    /// Gang build version string reported in `Register.gang_version`.
    pub gang_version: String,
    /// Maximum encoded and decoded `gRPC` message size on the worker session stream.
    pub max_message_size: NonZeroBytes,
    /// Transport compression used by [`RemoteCas`] in [`WorkerStores::ViaController`] mode.
    pub remote_compression: Compression,
}

/// Fatal errors returned by [`Worker::open`] or [`Worker::run`].
#[derive(Debug, thiserror::Error, gang_spi::PortFailure, gang_types::Fix)]
pub enum WorkerError {
    /// Worker specification or configuration was invalid.
    #[error("invalid worker configuration: {0}")]
    #[failure(config)]
    Config(String),
    /// Lazy execution was requested without prepared kernel task bounds.
    #[error("lazy input trees require enforced [limits.cgroup] task scopes")]
    #[failure(config)]
    #[fix("configure [limits.cgroup] with an enforced action task ceiling")]
    MissingMountTaskScopes,
    /// The prepared worker task scope could not enforce the configured runtime budget.
    #[cfg(target_os = "linux")]
    #[error("cannot enforce lazy worker task budget")]
    #[failure(config)]
    MountTaskBudget(#[source] crate::TaskBudgetError),
    /// The descriptor limit cannot support a lazy input lease slot.
    #[cfg(target_os = "linux")]
    #[error("cannot establish lazy worker descriptor budget")]
    #[failure(config)]
    MountLeaseBudget(#[source] crate::LeaseBudgetError),
    /// The startup probe could not obtain one of the newly configured slots.
    #[cfg(target_os = "linux")]
    #[error("no lazy input slot for startup probe")]
    #[failure(config)]
    MountProbeAdmission,
    /// The lazy mount probe could not execute successfully.
    #[cfg(target_os = "linux")]
    #[error("lazy input probe failed")]
    #[failure(config)]
    MountProbe(#[source] std::io::Error),
    /// Controller session failed fatally (for example certificate or principal revocation).
    #[error(transparent)]
    #[failure(transparent)]
    Session(#[from] SessionError),
    /// Preparing, retiring into, or draining `.graveyard` or `<work>` failed.
    #[error(transparent)]
    #[failure(backend)]
    Graveyard(#[from] GraveyardError),
    /// Too many unreclaimed action cgroups; the worker drained its accepted work and stopped.
    #[error("worker drained after action cgroup reclamation exhausted its retry budget")]
    #[failure(backend)]
    CgroupCleanupExhausted,
    /// A lazy mount helper did not exit before the advertised host health deadline.
    #[cfg(target_os = "linux")]
    #[error("worker drained after a VFS {0} remained live past the helper reap deadline")]
    #[failure(unavailable)]
    StuckVfsHelper(crate::StuckHelper),
    /// Opening or operating [`DiskCas`] or [`TreeCache`] failed.
    #[error("local cache failure: {0}")]
    #[failure(transparent)]
    #[fix(source)]
    Cache(#[from] PortError),
    /// The durable retirement marker could not be read or persisted.
    #[error(transparent)]
    #[failure(backend)]
    Retirement(#[from] PathIo),
}

#[derive(Debug)]
enum WorkerContentStore<C> {
    Direct(Arc<C>),
    Controller(ControllerCas),
}

#[derive(Debug)]
enum WorkerActionStore<A> {
    Direct(Arc<A>),
    Controller(ControllerCas),
}

#[derive(Debug, Clone)]
struct ControllerCas {
    channel: Arc<Mutex<Option<Channel>>>,
    config: RemoteCasConfig,
}

impl ControllerCas {
    fn client(&self) -> Result<RemoteCas, PortError> {
        let channel = self.channel.lock().clone().ok_or_else(|| {
            PortError::unavailable(std::io::Error::other("worker session is not connected"))
        })?;
        Ok(RemoteCas::with_config(channel, self.config.clone()))
    }
}

impl<C: ContentStore> ContentStore for WorkerContentStore<C> {
    fn invalidate_existence(&self, digests: &[Digest]) {
        if let Self::Direct(store) = self {
            store.invalidate_existence(digests);
        }
    }

    async fn find_missing(
        &self,
        digests: &[Digest],
        missing: &mut Vec<Digest>,
    ) -> Result<(), PortError> {
        match self {
            Self::Direct(store) => store.find_missing(digests, missing).await,
            Self::Controller(ctrl) => ctrl.client()?.find_missing(digests, missing).await,
        }
    }

    async fn read(
        &self,
        digest: Digest,
        range: ByteRange,
    ) -> Result<Option<BlobStream>, PortError> {
        match self {
            Self::Direct(store) => store.read(digest, range).await,
            Self::Controller(ctrl) => ctrl.client()?.read(digest, range).await,
        }
    }

    async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
        match self {
            Self::Direct(store) => store.write(digest, body).await,
            Self::Controller(ctrl) => ctrl.client()?.write(digest, body).await,
        }
    }

    fn usage(&self) -> Option<EngineStore> {
        match self {
            Self::Direct(store) => store.usage(),
            Self::Controller(_) => None,
        }
    }
}

impl<A: ActionStore> ActionStore for WorkerActionStore<A> {
    async fn open(&self, action: Digest) -> Result<Option<ActionRead>, PortError> {
        match self {
            Self::Direct(store) => store.open(action).await,
            Self::Controller(ctrl) => ctrl.client()?.open(action).await,
        }
    }

    async fn put(&self, action: Digest, result: Bytes) -> Result<(), PortError> {
        match self {
            Self::Direct(store) => store.put(action, result).await,
            Self::Controller(ctrl) => ctrl.client()?.put(action, result).await,
        }
    }

    fn usage(&self) -> Option<EngineStore> {
        match self {
            Self::Direct(store) => store.usage(),
            Self::Controller(_) => None,
        }
    }
}

/// Reports the reads of small blobs. `gang.worker.relay.reads` counts those asked of the
/// controller by `result`: `served`, `missed` (the controller lacked the blob), `failed` (refusal,
/// error, wrong bytes) or `overtaken` (S3 answered first); a counter, so each export interval
/// carries the reads of that interval and the metric sums. `gang.worker.read.duration` times every
/// small read by the same `result`, and `direct` for one read from S3 without asking the
/// controller: the seconds from the start of the read until its caller had the blob's stream.
fn small_reads(meter: &Meter) -> impl Fn(RelayResult, Duration) + Send + Sync + 'static {
    let reads = meter
        .u64_counter("gang.worker.relay.reads")
        .with_description("Blob reads asked of the controller before S3, by what became of them.")
        .build();
    let durations = meter
        .f64_histogram("gang.worker.read.duration")
        .with_unit("s")
        .with_description("Seconds a small blob read took, by what became of it.")
        .with_boundaries(vec![
            0.001, 0.002, 0.003, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.03, 0.05, 0.1, 0.25, 1.0,
        ])
        .build();
    move |result, elapsed| {
        let attributes = [KeyValue::new("result", result.name())];
        if result != RelayResult::Direct {
            reads.add(1, &attributes);
        }
        durations.record(elapsed.as_secs_f64(), &attributes);
    }
}

/// Reports `ResolveInputTree` attempts on `gang.worker.relay.tree_resolves` by `result`:
/// `served`, `partial`, `empty`, `failed`, or `overtaken`.
fn tree_resolves(meter: &Meter) -> impl Fn(TreeResolveResult, Duration) + Send + Sync + 'static {
    let calls = meter
        .u64_counter("gang.worker.relay.tree_resolves")
        .with_description("ResolveInputTree calls attempted by the worker, by outcome.")
        .build();
    move |result, _elapsed| {
        calls.add(1, &[KeyValue::new("result", result.name())]);
    }
}

/// Keeps the relay in step with the session: the controller that registered sets the limit, and
/// between sessions nobody is asked.
fn follow_session(relay: Option<&Relay>, event: &SessionEvent) {
    let Some(relay) = relay else {
        return;
    };
    match event {
        SessionEvent::Registered {
            small_blob_max_bytes,
            tree_resolve_max_bytes,
            ..
        } => {
            relay.adopt(*small_blob_max_bytes);
            relay.adopt_tree_limit(*tree_resolve_max_bytes);
        }
        SessionEvent::Disconnected { .. } => {
            relay.adopt(0);
            relay.adopt_tree_limit(0);
        }
        _ => {}
    }
}

struct ChannelCapturingConnector<Conn> {
    inner: Conn,
    shared: Arc<Mutex<Option<Channel>>>,
    relay: Option<Arc<Relay>>,
}

impl<Conn: SessionConnector> SessionConnector for ChannelCapturingConnector<Conn> {
    async fn connect(&mut self) -> Result<ConnectedChannel, ConnectError> {
        let connected = self.inner.connect().await?;
        *self.shared.lock() = Some(connected.channel.clone());
        if let Some(relay) = &self.relay {
            relay.set_channel(connected.relay.clone());
        }
        Ok(connected)
    }
}

fn confirmed_evacuation(
    epoch: Option<u64>,
    confirmation: proto::EvacuationConfirmed,
    signal: Option<gang_spi::WorkerEvacuation>,
) -> Option<proto::EvacuationReason> {
    let reason = match signal? {
        gang_spi::WorkerEvacuation::SpotInterruption => proto::EvacuationReason::SpotInterruption,
    };
    (epoch == Some(confirmation.epoch) && confirmation.reason == reason as i32).then_some(reason)
}

struct WorkerTelemetry {
    disk_cas: DiskCas,
    memory_capacity: Option<u64>,
    sampling: SamplingRegistry,
    evacuation: Option<tokio::sync::watch::Receiver<Option<gang_spi::WorkerEvacuation>>>,
    admission: tokio::sync::watch::Receiver<proto::AdmissionState>,
    #[cfg(target_os = "linux")]
    lazy_transfers: Option<Arc<LeaseTransfers>>,
}

impl TelemetrySource for WorkerTelemetry {
    fn slot_capacity(&self) -> Option<tokio::sync::watch::Receiver<u32>> {
        #[cfg(target_os = "linux")]
        {
            self.lazy_transfers
                .as_ref()
                .map(|transfers| transfers.retirements.slot_capacity())
        }
        #[cfg(not(target_os = "linux"))]
        None
    }

    fn start_session(&self) {
        self.sampling.start_session();
    }

    fn sample(&self) -> (gang_spi::WorkerCacheStats, Option<u64>) {
        (self.disk_cas.worker_cache_stats(), self.memory_capacity)
    }

    fn cpu_load(&self) -> Option<proto::WorkerLoad> {
        self.sampling.cpu_load()
    }

    fn inflight(&self) -> Vec<proto::AttemptUsageUpdate> {
        self.sampling.inflight_updates()
    }

    fn admission(&self) -> proto::AdmissionState {
        *self.admission.borrow()
    }

    fn evacuation(&self) -> proto::EvacuationReason {
        match self.evacuation.as_ref().and_then(|state| *state.borrow()) {
            Some(gang_spi::WorkerEvacuation::SpotInterruption) => {
                proto::EvacuationReason::SpotInterruption
            }
            None => proto::EvacuationReason::Unspecified,
        }
    }
}

/// Exports refusals as a synchronous counter, so each interval carries only that interval's
/// refusals, and the in-flight reservation as an observable gauge.
pub(crate) fn register_admission_metrics(meter: &Meter) -> ResidentAdmissionMetrics {
    let refusals = meter
        .u64_counter("gang.worker.cas.reservation_refusals")
        .with_description("Resident cache or scratch reservations refused")
        .build();
    let store = ResidentAdmissionMetrics::with_refusal_observer(move |refusal| {
        refusals.add(1, &[KeyValue::new("reason", refusal.as_str())]);
    });
    let gauge = store.clone();
    meter
        .u64_observable_gauge("gang.worker.cas.reserved_bytes")
        .with_description("Resident cache bytes reserved for in-flight publications")
        .with_unit("By")
        .with_callback(move |observer| observer.observe(gauge.sample().reserved_bytes, &[]))
        .build();
    store
}

struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct WorkerRuntime<C, A, K> {
    spec: WorkerRuntimeSpec,
    clock: K,
    tiered: Tiered<DiskCas, WorkerContentStore<C>>,
    action_store: WorkerActionStore<A>,
    tree_cache: Option<TreeCache>,
    dir_cache: DirectoryCache,
    recent_roots: RecentRoots,
    graveyard: Graveyard,
    sampling: SamplingRegistry,
    disk_reservations: ScratchLedger,
    shared_channel: Arc<Mutex<Option<Channel>>>,
    /// Small-blob reads through the controller, for workers that read the store directly.
    relay: Option<Arc<Relay>>,
    via_controller: bool,
    active_kills: Arc<Mutex<HashMap<String, KillTrigger>>>,
    executing_attempts: Arc<AtomicUsize>,
    #[cfg(target_os = "linux")]
    lazy_transfers: Option<Arc<LeaseTransfers>>,
}

struct AttemptControl {
    trigger: KillTrigger,
    waiter: KillWaiter,
    active: ActiveAttemptGuard,
}

struct ActiveAttemptGuard {
    attempt: String,
    active_kills: Arc<Mutex<HashMap<String, KillTrigger>>>,
    executing_attempts: Arc<AtomicUsize>,
    computing: bool,
}

impl ActiveAttemptGuard {
    fn finish_compute(&mut self) {
        if self.computing {
            self.computing = false;
            self.executing_attempts.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Drop for ActiveAttemptGuard {
    fn drop(&mut self) {
        self.finish_compute();
        self.active_kills.lock().remove(&self.attempt);
    }
}

struct RetireOnDrop<'a> {
    graveyard: &'a Graveyard,
    attempt_dir: Option<PathBuf>,
    walk_bytes: u64,
    cas_shared_bytes: u64,
}

impl RetireOnDrop<'_> {
    fn retire_now(mut self) -> Result<(), GraveyardError> {
        if let Some(dir) = self.attempt_dir.take() {
            self.graveyard
                .retire_attempt(&dir, self.walk_bytes, self.cas_shared_bytes)?;
        }
        Ok(())
    }
}

impl Drop for RetireOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(dir) = self.attempt_dir.take() {
            let _ = self
                .graveyard
                .retire_attempt(&dir, self.walk_bytes, self.cas_shared_bytes);
        }
    }
}

/// Process-lifetime native worker owning committed, content-addressed, and ledger-owned state
/// across controller session generations (`§6.2`–`§6.5`).
///
/// # Generation-boundary invariant
///
/// - **Process-scoped state** (held by `Worker` across generations): [`DiskCas`] (and its
///   exclusive directory lock), optional [`TreeCache`], [`DirectoryCache`], [`Graveyard`],
///   [`ScratchLedger`], optional lazy-mount [`LeaseTransfers`] broker, and durable
///   [`WorkerRetirement`] marker. The `<work>` sweep runs once in [`Self::open`] for crash
///   leftovers only; it is never a per-generation reset.
/// - **Generation-scoped state** (created in [`Self::run`] and dropped before it returns): the
///   controller session connector and shared gRPC channel, the generation's [`Tiered`] store and
///   [`WorkerActionStore`], [`SamplingRegistry`] / [`WorkerSampler`], [`WorkerTelemetry`],
///   admission watch state, active kill latches, and attempt tasks.
/// - **Boundary drainage**: before [`Self::run`] returns `Ok(self)` on a clean generation end,
///   running attempts are stopped and drained, in-flight slow CAS fetches are cancelled and
///   verified transfers drained, detached tree builds for drained attempts finish or are
///   cancelled and cleaned, and queued graveyard work finishes.
/// - **Failure split**: [`Self::run`] consumes `self` by value and returns `Ok(self)` only on a
///   clean generation end with intact process-scoped state. Any fatal session failure or error
///   indicating that process-scoped state may be corrupt (such as cgroup cleanup exhaustion,
///   stuck VFS helpers, or retirement marker persistence failure) closes and drops `self` before
///   returning `Err`, so an unsafe worker cannot reach a subsequent [`Self::run`].
pub struct Worker<K = gang_clock::SystemClock> {
    spec: WorkerRuntimeSpec,
    clock: K,
    disk_cas: DiskCas,
    tree_cache: Option<TreeCache>,
    dir_cache: DirectoryCache,
    recent_roots: RecentRoots,
    graveyard: Graveyard,
    graveyard_pending: Arc<GraveyardPending>,
    disk_reservations: ScratchLedger,
    retirement: WorkerRetirement,
    #[cfg(target_os = "linux")]
    lazy_transfers: Option<Arc<LeaseTransfers>>,
}

impl<K> Drop for Worker<K> {
    fn drop(&mut self) {
        if let Some(trees) = &self.tree_cache {
            trees.cancel();
        }
    }
}

impl<K> Worker<K>
where
    K: Clock + Clone + 'static,
{
    /// Opens a process-lifetime native worker on the local scratch volume described by `spec`.
    ///
    /// Validates `spec` and acquires (or adopts `fast_cas_lock`, verifying its directory inode
    /// matches `spec.fast_cas_directory`) the exclusive [`DiskCas`] directory lock **first**,
    /// refusing a second live holder immediately with [`WorkerError::Cache`] carrying
    /// [`Rejection::CacheDirectoryLocked`] before touching `<work>`, `.graveyard`, or `<trees>`.
    /// Only after holding the exclusive lock does it start the orphan reaper, load the durable
    /// retirement marker, sweep pre-existing crash leftovers under `spec.work_directory` once,
    /// and initialize the graveyard, lazy-mount broker, and input tree and directory caches.
    ///
    /// # Errors
    ///
    /// Returns [`WorkerError`] if configuration, `fast_cas_lock` directory identity, or host
    /// task/descriptor limits are invalid, [`DiskCas`] opening fails (including immediate refusal
    /// on a locked cache directory), loading the durable retirement marker fails, `<work>` /
    /// `.graveyard` startup preparation fails, or [`TreeCache`] opening fails.
    pub async fn open(
        spec: WorkerRuntimeSpec,
        clock: K,
        fast_cas_lock: Option<gang_os::DirectoryLock>,
    ) -> Result<Self, WorkerError> {
        verify_input_sandbox(&spec)?;
        if let Some(lock) = &fast_cas_lock {
            let same = lock
                .same_directory(&spec.fast_cas_directory)
                .map_err(|err| WorkerError::Cache(PortError::backend(err)))?;
            if !same {
                return Err(WorkerError::Config(format!(
                    "cache directory lock `{}` does not match fast_cas_directory `{}`",
                    lock.path().display(),
                    spec.fast_cas_directory.display(),
                )));
            }
        }

        let disk_reservations = ScratchLedger::new(spec.work_directory.clone())
            .with_scratch_wait(clock.clone(), spec.worker.scratch_wait.get());
        let disk_cas = match fast_cas_lock {
            Some(lock) => {
                DiskCas::open_locked(
                    lock,
                    spec.fast_cas_budget.get(),
                    disk_reservations.clone(),
                    spec.admission_metrics.clone(),
                )
                .await?
            }
            None => {
                DiskCas::open_with_admission_metrics(
                    &spec.fast_cas_directory,
                    spec.fast_cas_budget.get(),
                    disk_reservations.clone(),
                    spec.admission_metrics.clone(),
                )
                .await?
            }
        };

        start_orphan_reaper();
        let retirement = WorkerRetirement::load(spec.retirement_marker.clone())?;
        let work_dir = spec.work_directory.clone();
        tokio::task::spawn_blocking(move || sweep_work_root(&work_dir))
            .await
            .map_err(|err| WorkerError::Config(format!("work cleanup task failed: {err}")))??;

        let graveyard_pending = Arc::new(GraveyardPending::new());
        let graveyard = Graveyard::open(
            &spec.work_directory,
            spec.worker.graveyard_workers,
            Arc::clone(&graveyard_pending),
            None,
            spec.memory_pool
                .as_ref()
                .map_or_else(Default::default, |pool| pool.cleanup),
        )
        .await?;

        #[cfg(target_os = "linux")]
        let lazy_transfers = prepare_lazy_mode(&spec, &clock, &graveyard).await?;

        let tree_cache = open_optional_tree_cache(&spec, &graveyard, &disk_cas).await?;
        let dir_cache = DirectoryCache::new(spec.worker.directory_cache_budget);
        let recent_roots = RecentRoots::default();

        #[cfg(target_os = "linux")]
        log_vfs_resources(
            lazy_transfers.as_deref(),
            &disk_reservations,
            &disk_cas,
            None,
        );

        Ok(Self {
            spec,
            clock,
            disk_cas,
            tree_cache,
            dir_cache,
            recent_roots,
            graveyard,
            graveyard_pending,
            disk_reservations,
            retirement,
            #[cfg(target_os = "linux")]
            lazy_transfers,
        })
    }

    /// Returns the runtime specification this worker was opened with.
    #[must_use]
    pub const fn spec(&self) -> &WorkerRuntimeSpec {
        &self.spec
    }

    /// Runs one controller session generation until `stop` completes, a single-use worker
    /// finishes its attempt, or a fatal/corruption error occurs.
    ///
    /// Consumes `self` and returns `Ok(self)` only on a clean generation end whose
    /// process-scoped state remains intact. On `Err`, `self` has already been shut down and
    /// dropped.
    ///
    /// # Errors
    ///
    /// Returns [`WorkerError`] when the controller session fails fatally (such as certificate
    /// revocation), retirement persistence fails, action cgroup reclamation exhausts its retry
    /// budget, or a lazy-mount helper remains stuck past its reap deadline.
    pub async fn run<Conn, C, A>(
        self,
        stores: WorkerStores<C, A>,
        connector: Conn,
        stop: impl Future<Output = ()> + Send,
    ) -> Result<Self, WorkerError>
    where
        Conn: SessionConnector + 'static,
        C: ContentStore,
        A: ActionStore,
    {
        let generation = self.prepare_generation(stores);
        self.run_generation(generation, connector, stop).await
    }

    /// Shuts down process-scoped caches, drains pending CAS and graveyard work, and releases the
    /// cache directory lock.
    pub async fn close(self) {
        if let Some(trees) = &self.tree_cache {
            trees.shutdown().await;
        }
        self.disk_cas.drain().await;
        self.graveyard.drain().await;
        self.graveyard.set_sampling(None);
    }

    fn prepare_generation<C, A>(&self, stores: WorkerStores<C, A>) -> GenerationRuntime<C, A, K>
    where
        C: ContentStore,
        A: ActionStore,
    {
        let sampling = SamplingRegistry::new(
            self.spec.actions.cpu,
            self.spec.actions.memory,
            self.spec.actions.disk,
        );
        self.graveyard.set_sampling(Some(sampling.clone()));

        let shared_channel = Arc::new(Mutex::new(None));
        let remote_config = RemoteCasConfig {
            instance_name: self.spec.instance_name.clone(),
            compression: self.spec.remote_compression,
            max_batch_bytes: self.spec.worker.batch_blob_max.get().as_usize(),
            ..RemoteCasConfig::default()
        };
        let relay = matches!(stores, WorkerStores::Direct { .. }).then(|| {
            let meter = opentelemetry::global::meter("gang.worker.relay");
            Arc::new(
                Relay::new(
                    self.spec.instance_name.clone(),
                    Arc::new(self.clock.clone()),
                )
                .observing(small_reads(&meter))
                .observing_tree(tree_resolves(&meter)),
            )
        });
        let (slow_content, action_store, via_controller) = match stores {
            WorkerStores::Direct { content, actions } => (
                WorkerContentStore::Direct(content),
                WorkerActionStore::Direct(actions),
                false,
            ),
            WorkerStores::ViaController => {
                let ctrl = ControllerCas {
                    channel: Arc::clone(&shared_channel),
                    config: remote_config,
                };
                (
                    WorkerContentStore::Controller(ctrl.clone()),
                    WorkerActionStore::Controller(ctrl),
                    true,
                )
            }
        };

        let memory_capacity = self
            .spec
            .memory_pool
            .as_ref()
            .map(|pool| pool.capacity.as_u64());
        let sampler = prepare_sampler(
            &self.spec,
            sampling.clone(),
            Arc::clone(&self.graveyard_pending),
        );
        let (admission, admission_rx) = tokio::sync::watch::channel(proto::AdmissionState {
            retiring: self.retirement.retiring(),
            evacuating: proto::EvacuationReason::Unspecified as i32,
        });
        let telemetry = WorkerTelemetry {
            disk_cas: self.disk_cas.clone(),
            memory_capacity,
            sampling: sampling.clone(),
            evacuation: self.spec.evacuation.clone(),
            admission: admission_rx,
            #[cfg(target_os = "linux")]
            lazy_transfers: self.lazy_transfers.clone(),
        };

        let runtime = Arc::new(WorkerRuntime {
            spec: self.spec.clone(),
            clock: self.clock.clone(),
            tiered: Tiered::with_clock(
                self.disk_cas.clone(),
                slow_content,
                relay.clone(),
                Arc::new(self.clock.clone()),
            ),
            action_store,
            tree_cache: self.tree_cache.clone(),
            dir_cache: self.dir_cache.clone(),
            recent_roots: self.recent_roots.clone(),
            graveyard: self.graveyard.clone(),
            sampling,
            disk_reservations: self.disk_reservations.clone(),
            shared_channel,
            relay,
            via_controller,
            active_kills: Arc::new(Mutex::new(HashMap::new())),
            executing_attempts: Arc::new(AtomicUsize::new(0)),
            #[cfg(target_os = "linux")]
            lazy_transfers: self.lazy_transfers.clone(),
        });

        GenerationRuntime {
            runtime,
            sampler,
            telemetry,
            admission,
        }
    }

    async fn run_generation<Conn, C, A>(
        mut self,
        generation: GenerationRuntime<C, A, K>,
        connector: Conn,
        stop: impl Future<Output = ()> + Send,
    ) -> Result<Self, WorkerError>
    where
        Conn: SessionConnector + 'static,
        C: ContentStore,
        A: ActionStore,
    {
        let mut wrapped_connector = ChannelCapturingConnector {
            inner: connector,
            shared: Arc::clone(&generation.runtime.shared_channel),
            relay: generation.runtime.relay.clone(),
        };

        let sampler_stop = Arc::new(Notify::new());
        let sampler_stop_rx = Arc::clone(&sampler_stop);
        let sampler_clock = self.clock.clone();
        let sampler = generation.sampler;
        let sampler_task = AbortOnDrop(tokio::spawn(async move {
            sampler
                .run(&sampler_clock, sampler_stop_rx.notified())
                .await;
        }));

        #[cfg(target_os = "linux")]
        let max_inflight = self
            .lazy_transfers
            .as_deref()
            .map_or(0, LeaseTransfers::max_inflight);
        #[cfg(not(target_os = "linux"))]
        let max_inflight = 0;
        let session_config = build_session_config(&self.spec, max_inflight);
        let (events_tx, events_rx) = mpsc::channel(session_config.event_buffer.get());
        let session_stop = Arc::new(Notify::new());
        let session_stop_rx = Arc::clone(&session_stop);
        let session_clock = self.clock.clone();
        let telemetry = generation.telemetry;
        let session_task = AbortOnDrop(tokio::spawn(async move {
            run_session(
                &session_config,
                &mut wrapped_connector,
                &telemetry,
                &session_clock,
                events_tx,
                session_stop_rx.notified(),
            )
            .await
        }));

        let result = drive_worker_loop(
            &generation.runtime,
            &mut self.retirement,
            generation.admission,
            events_rx,
            &session_stop,
            session_task,
            &sampler_stop,
            sampler_task,
            stop,
        )
        .await;

        drain_generation_caches(&generation.runtime).await;
        drop(generation.runtime);
        self.graveyard.set_sampling(None);
        self.retirement.disconnect();

        #[cfg(target_os = "linux")]
        let vfs_settled = match &self.lazy_transfers {
            Some(transfers) => transfers
                .retirements
                .settle(transfers.max_inflight())
                .await
                .map_err(WorkerError::StuckVfsHelper),
            None => Ok(()),
        };
        #[cfg(not(target_os = "linux"))]
        let vfs_settled: Result<(), WorkerError> = Ok(());

        let cgroup_ok = if self.graveyard.cgroup_cordon_required() {
            Err(WorkerError::CgroupCleanupExhausted)
        } else {
            Ok(())
        };

        if let Err(error) = result.and(vfs_settled).and(cgroup_ok) {
            self.close().await;
            return Err(error);
        }
        Ok(self)
    }
}

async fn drain_generation_caches<C, A, K>(runtime: &WorkerRuntime<C, A, K>)
where
    C: ContentStore,
{
    // Cancel this generation's slow CAS fetches first (a detached tree build may be awaiting one),
    // wait for detached tree builds (including cancelled builds whose attempt waiters dropped)
    // without poisoning the process-scoped TreeCache, join verified CAS transfers, and drain the
    // graveyard pool.
    runtime.tiered.cancel_inflight();
    if let Some(trees) = &runtime.tree_cache {
        trees.drain().await;
    }
    // Direct stores are shared across certificate generations and remain owned by the caller.
    runtime.tiered.shutdown_inflight().await;
    runtime.graveyard.drain().await;
}

struct GenerationRuntime<C, A, K> {
    runtime: Arc<WorkerRuntime<C, A, K>>,
    sampler: WorkerSampler<SystemProbe>,
    telemetry: WorkerTelemetry,
    admission: tokio::sync::watch::Sender<proto::AdmissionState>,
}

fn prepare_sampler(
    spec: &WorkerRuntimeSpec,
    sampling: SamplingRegistry,
    graveyard_pending: Arc<GraveyardPending>,
) -> WorkerSampler<SystemProbe> {
    WorkerSampler::with_registry(
        SamplingConfig {
            cpu: spec.actions.cpu,
            physical_cpu_millicores: spec
                .properties
                .capacity(property::CPU_MILLICORES)
                .unwrap_or(0),
            memory: spec.actions.memory,
            disk: spec.actions.disk,
            memory_pool: spec.memory_pool.as_ref().map(|pool| pool.cgroup.clone()),
            work_directory: spec.work_directory.clone(),
            disk_per_instance_bytes: spec
                .properties
                .capacity(property::DISK_KB)
                .map_or(0, |kb| kb.saturating_mul(1024)),
        },
        sampling,
        SystemProbe::new(graveyard_pending),
    )
}

fn verify_input_sandbox(spec: &WorkerRuntimeSpec) -> Result<(), WorkerError> {
    if spec.input_trees == gang_config::InputTrees::Lazy
        && (!cfg!(target_os = "linux") || spec.properties.sandbox() != "bwrap")
    {
        return Err(WorkerError::Config(
            "lazy input trees require Linux and bwrap".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
async fn prepare_lazy_mode<K: Clock + Clone + 'static>(
    spec: &WorkerRuntimeSpec,
    clock: &K,
    graveyard: &Graveyard,
) -> Result<Option<Arc<LeaseTransfers>>, WorkerError> {
    if spec.input_trees != gang_config::InputTrees::Lazy {
        return Ok(None);
    }
    let vfs = &spec.worker.vfs;
    let soft_limit = rustix::process::getrlimit(rustix::process::Resource::Nofile).current;
    let leases = worker_lease_slots(spec, soft_limit).map_err(WorkerError::MountLeaseBudget)?;
    let pool = spec
        .memory_pool
        .as_ref()
        .ok_or(WorkerError::MissingMountTaskScopes)?;
    let scopes = pool
        .task_scopes
        .as_ref()
        .ok_or(WorkerError::MissingMountTaskScopes)?;
    let caller_tasks = crate::vfs_capacity::enforce_tasks(
        &spec.worker,
        scopes,
        leases.max_inflight(),
        spec.dedicated_tasks,
    )
    .map_err(WorkerError::MountTaskBudget)?;
    let transfers = Arc::new(LeaseTransfers::new(
        spec.worker.download_concurrency.get(),
        leases,
        vfs,
        caller_tasks,
        crate::vfs_broker::ReapPolicy {
            clock: Arc::new(clock.clone()),
            poll: pool.removal_poll.get(),
        },
    ));
    let probe = transfers.admit().ok_or(WorkerError::MountProbeAdmission)?;
    crate::vfs_probe::probe_worker(spec, clock, (graveyard, pool), probe)
        .await
        .map_err(WorkerError::MountProbe)?;
    Ok(Some(transfers))
}

#[cfg(target_os = "linux")]
fn worker_lease_slots(
    spec: &WorkerRuntimeSpec,
    soft_limit: Option<u64>,
) -> Result<LeaseSlots, crate::LeaseBudgetError> {
    let cpu_millicores = spec
        .properties
        .capacity(property::CPU_MILLICORES)
        .unwrap_or(0);
    LeaseSlots::new(soft_limit, &spec.worker.vfs, cpu_millicores, spec.lifetime)
}

async fn open_optional_tree_cache(
    spec: &WorkerRuntimeSpec,
    graveyard: &Graveyard,
    disk_cas: &DiskCas,
) -> Result<Option<TreeCache>, WorkerError> {
    let Some(trees_dir) = &spec.trees_directory else {
        return Ok(None);
    };
    let hook_graveyard = graveyard.clone();
    let config = TreeCacheConfig::from_worker_config(&spec.worker);
    let cache = TreeCache::open_with_evict_hook(
        trees_dir,
        Some(graveyard.dir().to_path_buf()),
        disk_cas.clone(),
        config,
        move |evicted| hook_graveyard.retire_evicted_tree(evicted),
    )
    .await?;
    Ok(Some(cache))
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn drive_worker_loop<C, A, K>(
    runtime: &Arc<WorkerRuntime<C, A, K>>,
    retirement: &mut WorkerRetirement,
    admission: tokio::sync::watch::Sender<proto::AdmissionState>,
    mut events_rx: mpsc::Receiver<SessionEvent>,
    session_stop: &Notify,
    mut session_task: AbortOnDrop<Result<(), SessionError>>,
    sampler_stop: &Notify,
    mut sampler_task: AbortOnDrop<()>,
    stop: impl Future<Output = ()> + Send,
) -> Result<(), WorkerError>
where
    C: ContentStore,
    A: ActionStore,
    K: Clock + Clone + 'static,
{
    let mut stop = pin!(stop);
    let mut attempt_tasks = JoinSet::new();
    let mut current_worker_id: Option<WorkerId> = None;
    let mut current_outbound: Option<SessionOutbound> = None;
    let mut controller_draining = false;
    let mut cleanup_draining = None;
    let mut leader_epoch = None;
    let mut single_use_claimed = false;
    let single_use = matches!(runtime.spec.lifetime, WorkerLifetime::SingleUse);
    let mut fatal_error: Option<WorkerError> = None;
    let mut session_finished = false;

    'worker: loop {
        if cleanup_draining.is_none()
            && let Some(error) = cleanup_cordon_reason(runtime)
        {
            tracing::warn!(%error, "worker cordoning after cleanup failed");
            cleanup_draining = Some(error);
            if let Some(outbound) = &current_outbound {
                let _ = outbound.going_away().await;
            }
        }
        if let Some(outbound) = &current_outbound
            && let Some(retired) = retirement.take_ack(attempt_tasks.is_empty())
        {
            let _ = outbound
                .send(proto::worker_message::Kind::Retired(retired))
                .await;
        }
        if attempt_tasks.is_empty() {
            if let Some(error) = cleanup_draining.take() {
                fatal_error = Some(error);
                break;
            }
            if single_use && single_use_claimed {
                break;
            }
        }

        tokio::select! {
            biased;
            () = &mut stop => {
                if let Some(outbound) = &current_outbound {
                    let _ = outbound.going_away().await;
                }
                cancel_all_attempts(&runtime.active_kills);
                break;
            }
            joined = &mut session_task.0 => {
                session_finished = true;
                match joined {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        fatal_error = Some(WorkerError::Session(err));
                    }
                    Err(join_err) => {
                        fatal_error = Some(WorkerError::Config(format!(
                            "worker session task failed: {join_err}"
                        )));
                    }
                }
                cancel_all_attempts(&runtime.active_kills);
                break;
            }
            Some(_) = attempt_tasks.join_next(), if !attempt_tasks.is_empty() => {}
            () = cleanup_cordon_requested(runtime), if cleanup_draining.is_none() => {}
            event = events_rx.recv() => {
                let Some(event) = event else {
                    break;
                };
                follow_session(runtime.relay.as_deref(), &event);
                match event {
                    SessionEvent::Registered {
                        worker_id,
                        outbound,
                        leader_epoch: registered_epoch,
                        ..
                    } => {
                        current_worker_id = Some(worker_id);
                        if cleanup_draining.is_some() {
                            let _ = outbound.going_away().await;
                        }
                        current_outbound = Some(outbound);
                        controller_draining = false;
                        leader_epoch = registered_epoch;
                    }
                    SessionEvent::SetDraining(draining) => {
                        controller_draining = draining;
                    }
                    SessionEvent::Retire(request) => {
                        if let Err(error) = retirement.request(leader_epoch, request) {
                            fatal_error = Some(error.into());
                            cancel_all_attempts(&runtime.active_kills);
                            break;
                        }
                        admission.send_modify(|state| state.retiring = retirement.retiring());
                    }
                    SessionEvent::EvacuationConfirmed(confirmation) => {
                        let signal = runtime.spec.evacuation.as_ref().and_then(|state| *state.borrow());
                        if let Some(reason) = confirmed_evacuation(leader_epoch, confirmation, signal) {
                            admission.send_modify(|state| state.evacuating = reason as i32);
                        }
                    }
                    SessionEvent::Kill { attempt, reason } => {
                        if let Some(trigger) = runtime.active_kills.lock().get(&attempt).cloned() {
                            let _ = trigger.kill(reason);
                        }
                    }
                    SessionEvent::Rehome => {
                        current_outbound = None;
                        while !attempt_tasks.is_empty() {
                            tokio::select! {
                                biased;
                                () = &mut stop => {
                                    cancel_all_attempts(&runtime.active_kills);
                                    break 'worker;
                                }
                                Some(_) = attempt_tasks.join_next() => {}
                            }
                        }
                    }
                    SessionEvent::Disconnected { ack, .. } => {
                        current_outbound = None;
                        current_worker_id = None;
                        leader_epoch = None;
                        retirement.disconnect();
                        cancel_all_attempts(&runtime.active_kills);
                        drain_attempts(&mut attempt_tasks).await;
                        let _ = ack.send(());
                    }
                    SessionEvent::Assign(assign) => {
                        let Some(outbound) = current_outbound.clone() else {
                            continue;
                        };
                        let Some(worker_id) = current_worker_id.clone() else {
                            continue;
                        };
                        let evacuating = admission.borrow().evacuating != proto::EvacuationReason::Unspecified as i32;
                        let draining = controller_draining
                            || cleanup_cordon_reason(runtime).is_some()
                            || retirement.retiring()
                            || evacuating
                            || (single_use && single_use_claimed);
                        if draining {
                            decline_draining(&outbound, &assign.attempt, &runtime.spec.work_directory).await;
                            continue;
                        }
                        let saturated = runtime.sampling.cpu_is_saturated(assign.priority);
                        if cpu_pressure_decline(saturated, &runtime.executing_attempts) {
                            let free = free_work_bytes(&runtime.spec.work_directory);
                            let _ = outbound
                                .decline(&assign.attempt, proto::DeclineReason::CpuPressure, free)
                                .await;
                            continue;
                        }
                        let requested_disk = assign.reservation.as_ref().map_or(0, |r| r.disk_bytes);
                        let ledger = runtime.disk_reservations.clone();
                        let admission = tokio::task::spawn_blocking(move || ledger.try_admit(requested_disk)).await;
                        let admission = match admission {
                            Ok(admission) => admission,
                            Err(err) => {
                                fatal_error = Some(WorkerError::Config(format!("scratch admission task failed: {err}")));
                                break;
                            }
                        };
                        let reservation = match admission {
                            Ok(guard) => guard,
                            Err(free) => {
                                let _ = outbound
                                    .decline(
                                        &assign.attempt,
                                        proto::DeclineReason::DiskShortage,
                                        free,
                                    )
                                    .await;
                                continue;
                            }
                        };
                        if cleanup_cordon_reason(runtime).is_some() {
                            drop(reservation);
                            decline_draining(&outbound, &assign.attempt, &runtime.spec.work_directory).await;
                            continue;
                        }
                        if outbound.accept(&assign.attempt).await.is_err() {
                            drop(reservation);
                            continue;
                        }
                        if single_use {
                            single_use_claimed = true;
                        }
                        let (kill_trigger, kill_waiter) = kill_channel();
                        runtime.active_kills.lock().insert(assign.attempt.clone(), kill_trigger.clone());
                        runtime.sampling.admit_assignment(assign.assign_seq);
                        runtime.executing_attempts.fetch_add(1, Ordering::AcqRel);
                        let active_guard = ActiveAttemptGuard { attempt: assign.attempt.clone(), active_kills: Arc::clone(&runtime.active_kills), executing_attempts: Arc::clone(&runtime.executing_attempts), computing: true };
                        let rt = Arc::clone(runtime);
                        attempt_tasks.spawn(async move {
                            execute_assigned_attempt(
                                rt,
                                *assign,
                                worker_id,
                                outbound,
                                reservation,
                                AttemptControl {
                                    trigger: kill_trigger,
                                    waiter: kill_waiter,
                                    active: active_guard,
                                },
                            )
                            .await;
                        });
                    }
                }
            }
        }
    }

    drain_attempts(&mut attempt_tasks).await;
    if !session_finished {
        session_stop.notify_one();
        match (&mut session_task.0).await {
            Ok(Err(err)) if fatal_error.is_none() => {
                fatal_error = Some(WorkerError::Session(err));
            }
            Err(join_err) if fatal_error.is_none() => {
                fatal_error = Some(WorkerError::Config(format!(
                    "worker session task failed: {join_err}"
                )));
            }
            _ => {}
        }
    }
    sampler_stop.notify_one();
    let _ = (&mut sampler_task.0).await;

    if let Some(err) = fatal_error {
        return Err(err);
    }
    Ok(())
}

async fn decline_draining(outbound: &SessionOutbound, attempt: &str, work_directory: &Path) {
    let _ = outbound
        .decline(
            attempt,
            proto::DeclineReason::Draining,
            free_work_bytes(work_directory),
        )
        .await;
}

fn cleanup_cordon_reason<C, A, K>(runtime: &WorkerRuntime<C, A, K>) -> Option<WorkerError> {
    #[cfg(target_os = "linux")]
    if let Some(helper) = runtime
        .lazy_transfers
        .as_ref()
        .and_then(|transfers| transfers.retirements.stuck())
    {
        return Some(WorkerError::StuckVfsHelper(helper));
    }
    runtime
        .graveyard
        .cgroup_cordon_required()
        .then_some(WorkerError::CgroupCleanupExhausted)
}

async fn cleanup_cordon_requested<C, A, K>(runtime: &WorkerRuntime<C, A, K>) {
    #[cfg(target_os = "linux")]
    if let Some(transfers) = runtime.lazy_transfers.as_ref() {
        tokio::select! {
            () = runtime.graveyard.cgroup_cordon_requested() => {},
            () = transfers.retirements.cordon_requested() => {},
        }
        return;
    }
    runtime.graveyard.cgroup_cordon_requested().await;
}

async fn drain_attempts(tasks: &mut JoinSet<()>) {
    while tasks.join_next().await.is_some() {}
}

fn cpu_pressure_decline(saturated: bool, executing_attempts: &AtomicUsize) -> bool {
    saturated && executing_attempts.load(Ordering::Acquire) > 0
}

fn cancel_all_attempts(active_kills: &Mutex<HashMap<String, KillTrigger>>) {
    let triggers: Vec<KillTrigger> = active_kills.lock().values().cloned().collect();
    for trigger in triggers {
        let _ = trigger.kill(proto::KillReason::Cancelled);
    }
}

async fn execute_assigned_attempt<C, A, K>(
    runtime: Arc<WorkerRuntime<C, A, K>>,
    assign: proto::Assign,
    worker_id: WorkerId,
    outbound: SessionOutbound,
    reservation: AttemptReservation,
    control: AttemptControl,
) where
    C: ContentStore,
    A: ActionStore,
    K: Clock + Clone + 'static,
{
    let AttemptControl {
        trigger: kill_trigger,
        waiter: kill_waiter,
        active: mut active_guard,
    } = control;
    let worker_start = runtime.clock.wall();
    let attempt_id = match AttemptId::try_from(assign.attempt.as_str()) {
        Ok(id) => id,
        Err(error) => {
            let status = rpc_status(rpc_proto::Code::InvalidArgument, error.to_string());
            send_attempt_status(&outbound, &assign.attempt, status, None).await;
            return;
        }
    };

    let input_fetch_start = runtime.clock.wall();
    let tiered = runtime
        .tiered
        .track_reads()
        .for_attempt(reservation.quota());
    let (staging, mut input_fetch) =
        stage_assigned_attempt(&runtime, &assign, &kill_waiter, &reservation, &tiered).await;
    let mut staged = match staging {
        Ok(staged) => staged,
        Err(status) => {
            let _ = runtime.graveyard.retire_attempt(
                &runtime.spec.work_directory.join(attempt_id.as_str()),
                0,
                0,
            );
            release_reservation(&runtime, &attempt_id, reservation);
            send_attempt_status(&outbound, attempt_id.as_str(), status, Some(input_fetch)).await;
            return;
        }
    };
    let input_fetch_completed = runtime.clock.wall();

    let attempt_dir = staged.attempt_dir().to_path_buf();
    let mut retire_guard = RetireOnDrop {
        graveyard: &runtime.graveyard,
        attempt_dir: Some(attempt_dir),
        walk_bytes: 0,
        cas_shared_bytes: 0,
    };

    let run_spec = build_run_spec(&runtime.spec, &assign, &attempt_id, &staged);
    let run_outcome =
        match run_staged_attempt(&runtime, &staged, &run_spec, &kill_waiter, kill_trigger).await {
            Ok(outcome) => outcome,
            Err(status) => {
                staged.release_for_upload();
                drain_staged_attempt(&mut staged, &tiered).await;
                let _ = retire_guard.retire_now();
                release_reservation(&runtime, &attempt_id, reservation);
                send_attempt_status(&outbound, attempt_id.as_str(), status, Some(input_fetch))
                    .await;
                return;
            }
        };
    // Release TreeLeases and input CasPins immediately on child exit BEFORE upload (`§6.3`).
    staged.release_for_upload();
    retire_guard.walk_bytes = run_outcome.usage.peak_disk_bytes.unwrap_or(0);

    // Match the controller compute lifecycle before reporting process exit.
    active_guard.finish_compute();

    // Emit `ConnectRequest::Executed` immediately before upload (`§6.4`).
    let executed_proto = run_outcome.to_executed_proto(&attempt_id);
    if outbound.executed(executed_proto.clone()).await.is_err() {
        drain_staged_attempt(&mut staged, &tiered).await;
        let _ = retire_guard.retire_now();
        release_reservation(&runtime, &attempt_id, reservation);
        return;
    }

    let mut outcome = finalize_executed_attempt(
        &runtime,
        &assign,
        &attempt_id,
        &mut staged,
        &tiered,
        run_outcome,
        executed_proto.status,
        worker_id,
        worker_start,
        input_fetch_start,
        input_fetch_completed,
        &mut retire_guard,
        &kill_waiter,
    )
    .await;
    drain_staged_attempt(&mut staged, &tiered).await;
    record_reads(&mut input_fetch, tiered.read_stats());
    outcome.input_fetch = Some(input_fetch);
    let _ = retire_guard.retire_now();
    release_reservation(&runtime, &attempt_id, reservation);
    let _ = outbound.completed(outcome).await;
}

fn release_reservation<C: ContentStore, A, K>(
    runtime: &WorkerRuntime<C, A, K>,
    attempt: &AttemptId,
    reservation: AttemptReservation,
) {
    drop(reservation);
    #[cfg(target_os = "linux")]
    log_vfs_resources(
        runtime.lazy_transfers.as_deref(),
        &runtime.disk_reservations,
        runtime.tiered.disk(),
        Some(attempt),
    );
    #[cfg(not(target_os = "linux"))]
    let _ = (runtime, attempt);
}

#[cfg(target_os = "linux")]
fn log_vfs_resources(
    lazy_transfers: Option<&LeaseTransfers>,
    disk_reservations: &ScratchLedger,
    disk_cas: &DiskCas,
    attempt: Option<&AttemptId>,
) {
    let Some(transfers) = lazy_transfers else {
        return;
    };
    let usage = disk_reservations.live_usage();
    tracing::info!(target: "gang_engine::vfs_resources",
        phase = if attempt.is_some() { "settled" } else { "start" },
        attempt = attempt.map(AttemptId::as_str),
        leases_outstanding = transfers.outstanding(),
        resident_pins = disk_cas.pinned_objects(),
        attempt_promised_bytes = usage.attempt_promised,
        attempt_owned_bytes = usage.attempt_owned,
        store_promised_bytes = usage.store_promised,
        store_owned_bytes = usage.store_owned,
        "lazy input resources"
    );
}

async fn run_staged_attempt<C, A, K>(
    runtime: &WorkerRuntime<C, A, K>,
    staged: &StagedAttempt,
    spec: &RunSpec,
    kill: &KillWaiter,
    trigger: KillTrigger,
) -> Result<RunOutcome, rpc_proto::Status>
where
    C: ContentStore,
    A: ActionStore,
    K: Clock + Clone + 'static,
{
    let cgroup_cleanup = runtime
        .spec
        .memory_pool
        .as_ref()
        .map(|pool| (&runtime.graveyard, pool));
    #[cfg(not(target_os = "linux"))]
    let _ = staged;
    #[cfg(target_os = "linux")]
    if let Some(lazy) = staged.lazy() {
        let supervisor = lazy
            .mount
            .pidfd()
            .ok_or_else(|| rpc_status(rpc_proto::Code::Unavailable, "input mount unavailable"))?;
        let admission = lazy.mount.admission().ok_or_else(|| {
            rpc_status(
                rpc_proto::Code::Unavailable,
                "input mount admission unavailable",
            )
        })?;
        let runner = crate::worker_runner::run_attempt_in_mount(
            spec,
            &runtime.clock,
            Some(&runtime.sampling),
            kill.clone(),
            trigger.clone(),
            crate::worker_runner::MountedLaunch {
                supervisor,
                admission,
            },
            cgroup_cleanup,
        );
        tokio::pin!(runner);
        let result = tokio::select! {
            result = &mut runner => result,
            () = lazy.mount.crashed().cancelled() => {
                let _ = trigger.kill(proto::KillReason::Unspecified);
                runner.await
            }
        };
        let runner_error = match result {
            Ok(outcome) if outcome.kill != Some(proto::KillReason::Unspecified) => {
                return Ok(outcome);
            }
            Ok(_) => None,
            Err(error) => Some(error),
        };
        if let Some(reason) = kill
            .reason()
            .filter(|reason| *reason != proto::KillReason::Unspecified)
        {
            return Err(attempt_kill_status(reason));
        }
        return Err(lazy_failure_status(runtime, lazy).await.unwrap_or_else(
            || match runner_error {
                Some(error) if !lazy.mount.crashed().is_cancelled() => runner_error_status(&error),
                _ => rpc_status(rpc_proto::Code::Unavailable, "input mount failed"),
            },
        ));
    }
    run_attempt(
        spec,
        &runtime.clock,
        Some(&runtime.sampling),
        kill.clone(),
        trigger,
        cgroup_cleanup,
    )
    .await
    .map_err(|error| runner_error_status(&error))
}

async fn drain_staged_attempt<C: ContentStore>(
    staged: &mut StagedAttempt,
    tiered: &Tiered<DiskCas, WorkerContentStore<C>>,
) {
    #[cfg(not(target_os = "linux"))]
    let _ = staged;
    #[cfg(target_os = "linux")]
    if let Some(lazy) = staged.take_lazy() {
        lazy.mount.cancel().await;
    }
    tiered.drain_attempt().await;
}

async fn send_attempt_status(
    outbound: &SessionOutbound,
    attempt: &str,
    status: rpc_proto::Status,
    input_fetch: Option<proto::InputFetchStats>,
) {
    let mut completed = completed_status(attempt.to_owned(), status);
    completed.input_fetch = input_fetch;
    let _ = outbound.completed(completed).await;
}

#[allow(clippy::too_many_arguments)]
async fn finalize_executed_attempt<C, A, K>(
    runtime: &WorkerRuntime<C, A, K>,
    assign: &proto::Assign,
    attempt_id: &AttemptId,
    staged: &mut StagedAttempt,
    tiered: &Tiered<DiskCas, WorkerContentStore<C>>,
    run_outcome: RunOutcome,
    executed_status: Option<rpc_proto::Status>,
    worker_id: WorkerId,
    worker_start: Timestamp,
    input_fetch_start: Timestamp,
    input_fetch_completed: Timestamp,
    retire_guard: &mut RetireOnDrop<'_>,
    kill_waiter: &KillWaiter,
) -> proto::Completed
where
    C: ContentStore,
    A: ActionStore,
    K: Clock + Clone + 'static,
{
    #[cfg(target_os = "linux")]
    if let Some(lazy) = staged.lazy()
        && kill_waiter
            .reason()
            .is_none_or(|reason| reason == proto::KillReason::Unspecified)
    {
        if let Some(status) = lazy_failure_status(runtime, lazy).await {
            return completed_status(attempt_id.as_str().to_owned(), status);
        }
        if lazy.mount.crashed().is_cancelled() {
            return completed_status(
                attempt_id.as_str().to_owned(),
                rpc_status(rpc_proto::Code::Unavailable, "input mount failed"),
            );
        }
    }
    if let Some(reason) = kill_waiter.reason() {
        return completed_status(attempt_id.as_str().to_owned(), attempt_kill_status(reason));
    }
    if let Some(kill_reason) = run_outcome.kill {
        let status = executed_status.unwrap_or_else(|| {
            rpc_status(
                rpc_proto::Code::Aborted,
                format!("attempt terminated ({kill_reason:?})"),
            )
        });
        return completed_status(attempt_id.as_str().to_owned(), status);
    }
    match resolve_action_digest(assign) {
        Ok(action_digest) => {
            finish_upload_and_build_completed(
                runtime,
                assign,
                attempt_id,
                action_digest,
                staged,
                tiered,
                run_outcome,
                worker_id,
                worker_start,
                input_fetch_start,
                input_fetch_completed,
                retire_guard,
                kill_waiter,
            )
            .await
        }
        Err(status) => completed_status(attempt_id.as_str().to_owned(), status),
    }
}

async fn stage_assigned_attempt<C, A, K>(
    runtime: &WorkerRuntime<C, A, K>,
    assign: &proto::Assign,
    kill_waiter: &KillWaiter,
    reservation: &AttemptReservation,
    tiered: &Tiered<DiskCas, WorkerContentStore<C>>,
) -> (
    Result<StagedAttempt, rpc_proto::Status>,
    proto::InputFetchStats,
)
where
    C: ContentStore,
    A: ActionStore,
    K: Clock + Clone + 'static,
{
    let started = runtime.clock.monotonic();
    let remote_tree = remote_tree_source(runtime);

    let stage_config = StageConfig::from_worker_config(&runtime.spec.worker);
    let blocking = BlockingScope::new();
    #[cfg(target_os = "linux")]
    let mut starting = None;
    let stage = async {
        #[cfg(target_os = "linux")]
        if let Some(transfers) = &runtime.lazy_transfers {
            let leases = transfers
                .admit()
                .ok_or_else(|| CapacityFailure::VfsLeaseBudget.status())?;
            return crate::worker_staging::stage_lazy_in_worker(
                assign,
                &runtime.spec.work_directory,
                &runtime.spec.entrypoint,
                tiered,
                &runtime.dir_cache,
                remote_tree.as_ref(),
                Some(&runtime.recent_roots),
                &stage_config,
                &blocking,
                leases,
                &runtime.spec.worker.vfs,
                runtime.clock.clone(),
                assign
                    .attempt_deadline
                    .as_ref()
                    .and_then(proto_timestamp_to_wall)
                    .unwrap_or_else(|| {
                        runtime.clock.wall()
                            + runtime
                                .spec
                                .worker
                                .attempt_budget(runtime.spec.actions.timeout)
                    }),
                &mut starting,
            )
            .await
            .map_err(|error| staging_error_status(&error));
        }
        stage_attempt_in_worker(
            assign,
            &runtime.spec.work_directory,
            tiered,
            runtime.tree_cache.as_ref(),
            &runtime.dir_cache,
            remote_tree.as_ref(),
            Some(&runtime.recent_roots),
            &stage_config,
            &blocking,
        )
        .await
        .map_err(|error| staging_error_status(&error))
    };
    let staged_result = tokio::select! {
        biased;
        reason = kill_waiter.wait() => {
            Ok(Err(attempt_kill_status(reason)))
        }
        result = runtime.clock.timeout(
            runtime.spec.worker.download_timeout.get(),
            Box::pin(stage),
        ) => result,
    };

    let staged = staged_result.unwrap_or_else(|_| Err(staging_timeout_status()));
    let elapsed = runtime.clock.monotonic().saturating_duration_since(started);
    if staged.is_err() {
        #[cfg(target_os = "linux")]
        if let Some(starting) = starting.take() {
            starting.cancel().await;
        }
        blocking.cancel_and_join().await;
        tiered.drain_attempt().await;
    }
    let reads = tiered.read_stats();
    log_scratch_usage(
        &assign.attempt,
        reservation,
        &runtime.disk_reservations,
        tiered.disk(),
    );
    let remote_source = if runtime.via_controller {
        proto::InputFetchSource::Controller
    } else {
        proto::InputFetchSource::Direct
    };
    let mut stats = proto::InputFetchStats {
        elapsed_millis: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        remote_source: remote_source.into(),
        ..proto::InputFetchStats::default()
    };
    record_reads(&mut stats, reads);
    (staged, stats)
}

/// Copies an attempt's read tally into its report.
fn record_reads(stats: &mut proto::InputFetchStats, reads: ReadStats) {
    stats.local_blobs = reads.local_blobs;
    stats.local_bytes = reads.local_bytes;
    stats.remote_blobs = reads.remote_blobs;
    stats.remote_bytes = reads.remote_bytes;
    stats.relayed_blobs = reads.relayed_blobs;
    stats.relayed_bytes = reads.relayed_bytes;
    stats.tree_levels = reads.tree_levels;
    stats.tree_wait_micros = u64::try_from(reads.tree_wait.as_micros()).unwrap_or(u64::MAX);
    stats.dir_cache_hits = reads.dir_cache_hits;
    stats.dir_disk_hits = reads.dir_disk_hits;
    stats.dir_relayed = reads.dir_relayed;
    stats.dir_s3 = reads.dir_s3;
}

fn remote_tree_source<C, A, K>(runtime: &WorkerRuntime<C, A, K>) -> Option<RemoteTreeSource> {
    if !runtime.via_controller {
        return None;
    }
    Some(RemoteTreeSource {
        channel: runtime.shared_channel.lock().clone()?,
        instance_name: runtime.spec.instance_name.clone(),
        max_message_size: runtime.spec.max_message_size,
    })
}

fn log_scratch_usage(
    attempt: &str,
    reservation: &AttemptReservation,
    ledger: &ScratchLedger,
    disk: &DiskCas,
) {
    let usage = reservation.usage();
    let store_usage = ledger.store_usage();
    tracing::info!(
        attempt,
        scratch_reserved_bytes = usage.reserved,
        scratch_grown_bytes = usage.grown,
        scratch_promised_bytes = usage.promised,
        scratch_owned_bytes = usage.owned,
        scratch_peak_bytes = usage.peak,
        store_scratch_promised_bytes = store_usage.promised,
        store_scratch_owned_bytes = store_usage.owned,
        store_scratch_peak_bytes = store_usage.peak,
        store_local_corruptions = disk.local_corruptions(),
        store_warm_verifications = disk.warm_verifications(),
        store_warm_verified_bytes = disk.warm_verified_bytes(),
        "attempt scratch usage"
    );
}

#[allow(clippy::too_many_arguments)]
async fn finish_upload_and_build_completed<C, A, K>(
    runtime: &WorkerRuntime<C, A, K>,
    assign: &proto::Assign,
    attempt_id: &AttemptId,
    action_digest: Digest,
    staged: &mut StagedAttempt,
    tiered: &Tiered<DiskCas, WorkerContentStore<C>>,
    run_outcome: RunOutcome,
    worker_id: WorkerId,
    worker_start: Timestamp,
    input_fetch_start: Timestamp,
    input_fetch_completed: Timestamp,
    retire_guard: &mut RetireOnDrop<'_>,
    kill_waiter: &KillWaiter,
) -> proto::Completed
where
    C: ContentStore,
    A: ActionStore,
    K: Clock + Clone + 'static,
{
    #[cfg(target_os = "linux")]
    if staged
        .lazy()
        .is_some_and(|lazy| lazy.mount.root().is_none())
    {
        return completed_status(
            attempt_id.as_str().to_owned(),
            rpc_status(rpc_proto::Code::Unavailable, "input mount unavailable"),
        );
    }
    let action_usage = run_outcome.action_usage();
    let upload_input = UploadInput {
        action_digest,
        do_not_cache: assign.do_not_cache,
        exit_code: run_outcome.exit_code,
        command: staged.command(),
        work_dir: staged.work_dir(),
        working_dir: staged.working_dir(),
        stdout: Some(captured_for_upload(run_outcome.stdout)),
        stderr: Some(captured_for_upload(run_outcome.stderr)),
        action_usage,
        timing: ExecutionTiming {
            worker: worker_id.as_str().to_owned(),
            queued: None,
            worker_start: Some(worker_start),
            input_fetch_start: Some(input_fetch_start),
            input_fetch_completed: Some(input_fetch_completed),
            execution_start: Some(run_outcome.started),
            execution_completed: Some(run_outcome.finished),
        },
    };

    let deadline = runtime.clock.monotonic() + runtime.spec.worker.upload_timeout.get();
    let outcome =
        match collect_attempt_outputs(runtime, staged, tiered, upload_input, deadline, kill_waiter)
            .await
        {
            Ok(outcome) => outcome,
            Err(status) => return completed_status(attempt_id.as_str().to_owned(), status),
        };
    #[cfg(target_os = "linux")]
    if let Some(lazy) = staged.take_lazy() {
        let publication = (outcome.action_result.exit_code == 0 && !assign.do_not_cache).then_some(
            OutputPublication {
                action: action_digest,
                result: &outcome.action_result,
            },
        );
        if let Err(status) = finish_mounted_outputs(
            runtime,
            lazy,
            tiered,
            attempt_id,
            publication,
            deadline,
            kill_waiter,
        )
        .await
        {
            return completed_status(attempt_id.as_str().to_owned(), status);
        }
    }
    retire_guard.cas_shared_bytes = outcome.cas_shared_bytes;
    proto::Completed {
        attempt: attempt_id.as_str().to_owned(),
        outcome: Some(proto::completed::Outcome::Result(outcome.action_result)),
        input_fetch: None,
    }
}

async fn collect_attempt_outputs<C, A, K>(
    runtime: &WorkerRuntime<C, A, K>,
    staged: &StagedAttempt,
    tiered: &Tiered<DiskCas, WorkerContentStore<C>>,
    input: UploadInput<'_>,
    deadline: Tick,
    kill: &KillWaiter,
) -> Result<UploadOutcome, rpc_proto::Status>
where
    C: ContentStore,
    A: ActionStore,
    K: Clock + Clone + 'static,
{
    #[cfg(not(target_os = "linux"))]
    let _ = (staged, tiered);
    let blocking = BlockingScope::new();
    let config = UploadConfig::from_worker_config(&runtime.spec.worker);
    let upload = async {
        #[cfg(target_os = "linux")]
        if let Some(lazy) = staged.lazy() {
            use rustix::fs::{self, Mode, OFlags};
            use std::os::fd::AsFd as _;

            let root = lazy.mount.root().ok_or_else(|| UploadError::Io {
                path: staged.work_dir().to_path_buf(),
                source: std::io::Error::other("input mount unavailable"),
            })?;
            let upper_path = staged.attempt_dir().join("vfs-upper");
            let upper = fs::open(
                &upper_path,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|source| UploadError::Io {
                path: upper_path,
                source: source.into(),
            })?;
            return crate::worker_upload::collect_mounted_outputs_with_scope(
                input,
                crate::worker_upload::MountedOutputs {
                    merged: root,
                    upper: upper.as_fd(),
                    lower_root: lazy.root,
                    lower_dirs: &lazy.directories,
                },
                tiered,
                &runtime.clock,
                &config,
                &blocking,
            )
            .await;
        }
        upload_outputs_with_scope(
            input,
            &runtime.tiered,
            Some(&runtime.action_store),
            &runtime.clock,
            &config,
            &blocking,
        )
        .await
    };
    let mount_crashed = async {
        #[cfg(target_os = "linux")]
        if let Some(lazy) = staged.lazy() {
            return lazy.mount.crashed().cancelled().await;
        }
        std::future::pending::<()>().await;
    };
    let result = tokio::select! {
        biased;
        reason = kill.wait() => Err(attempt_kill_status(reason)),
        () = mount_crashed => Err(rpc_status(rpc_proto::Code::Unavailable, "input mount failed")),
        result = runtime.clock.timeout_at(deadline, Box::pin(upload)) => match result {
            Ok(result) => result.map_err(|error| upload_error_status(&error)),
            Err(_) => Err(upload_timeout_status()),
        },
    };
    #[cfg(target_os = "linux")]
    if let Some(lazy) = staged.lazy() {
        if result.is_err() || lazy.mount.failure().is_some() {
            lazy.mount.abort();
        }
        blocking.cancel_and_join().await;
        if kill
            .reason()
            .is_none_or(|reason| reason == proto::KillReason::Unspecified)
            && let Some(failure) = lazy_failure_status(runtime, lazy).await
        {
            return Err(failure);
        }
        return result;
    }
    if result.is_err() {
        blocking.cancel_and_join().await;
    }
    result
}

#[cfg(target_os = "linux")]
struct OutputPublication<'a> {
    action: Digest,
    result: &'a gang_reapi::build::bazel::remote::execution::v2::ActionResult,
}

#[cfg(target_os = "linux")]
async fn finish_mounted_outputs<C, A, K>(
    runtime: &WorkerRuntime<C, A, K>,
    mut lazy: crate::worker_staging::LazyTree,
    tiered: &Tiered<DiskCas, WorkerContentStore<C>>,
    attempt: &AttemptId,
    publication: Option<OutputPublication<'_>>,
    deadline: Tick,
    kill: &KillWaiter,
) -> Result<(), rpc_proto::Status>
where
    C: ContentStore,
    A: ActionStore,
    K: Clock + Clone + 'static,
{
    use prost::Message as _;

    let drain_start = runtime.clock.monotonic();
    let finished = tokio::select! {
        biased;
        reason = kill.wait() => {
            lazy.mount.cancel().await;
            return Err(attempt_kill_status(reason));
        }
        result = runtime.clock.timeout_at(deadline, lazy.mount.finish()) => {
            let Ok(result) = result else {
                lazy.mount.cancel().await;
                return Err(upload_timeout_status());
            };
            result
        }
    };
    if let Some(failure) = lazy_failure_status(runtime, &lazy).await {
        lazy.mount.cancel().await;
        return Err(failure);
    }
    let Ok(stats) = finished else {
        lazy.mount.cancel().await;
        return Err(rpc_status(
            rpc_proto::Code::Unavailable,
            "input mount failed",
        ));
    };
    tiered.drain_attempt().await;
    let elapsed = runtime
        .clock
        .monotonic()
        .saturating_duration_since(drain_start);
    tracing::info!(%attempt, read_bytes = stats.read_bytes, demand_nodes = stats.demand_nodes,
        executable_acquisitions = stats.executable_acquisitions,
        shed_requests = stats.shed_requests,
        drain_millis = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        "lazy input demand");
    if let Some(reason) = kill.reason() {
        return Err(attempt_kill_status(reason));
    }
    let Some(publication) = publication else {
        return Ok(());
    };
    let put = runtime.action_store.put(
        publication.action,
        Bytes::from(publication.result.encode_to_vec()),
    );
    let result = tokio::select! {
        biased;
        reason = kill.wait() => return Err(attempt_kill_status(reason)),
        result = runtime.clock.timeout_at(deadline, put) => result,
    };
    result
        .map_err(|_| upload_timeout_status())?
        .map_err(|error| rpc_status(rpc_proto::Code::Unavailable, error.to_string()))
}

#[cfg(target_os = "linux")]
async fn lazy_failure_status<C, A, K>(
    runtime: &WorkerRuntime<C, A, K>,
    lazy: &crate::worker_staging::LazyTree,
) -> Option<rpc_proto::Status>
where
    C: ContentStore,
    A: ActionStore,
    K: Clock + Clone + 'static,
{
    let failure = lazy.mount.failure()?;
    Some(lease_failure_status(runtime, failure, lazy.root, &lazy.directories).await)
}

#[cfg(target_os = "linux")]
async fn lease_failure_status<C, A, K>(
    runtime: &WorkerRuntime<C, A, K>,
    failure: &LeaseFailure,
    root: Digest,
    directories: &HashMap<Digest, gang_reapi::build::bazel::remote::execution::v2::Directory>,
) -> rpc_proto::Status
where
    C: ContentStore,
    A: ActionStore,
    K: Clock + Clone + 'static,
{
    use gang_spi::{Rejection, Subject};
    let LeaseFailure::Backing { digest, cause } = failure else {
        return CapacityFailure::VfsLeaseBudget.status();
    };
    if let PortError::NotFound(Subject::Blob(_)) = cause {
        let missing = crate::worker_staging::expand_missing_input_blobs(
            vec![*digest],
            root,
            directories,
            &runtime.tiered,
            None,
        )
        .await
        .unwrap_or_else(|_| vec![*digest]);
        return gang_reapi::missing_blobs_rpc_status(
            &missing,
            format!("missing {} input blob(s)", missing.len()),
        );
    }
    let code = match cause {
        PortError::Rejected {
            reason: Rejection::DigestMismatch,
            ..
        } => rpc_proto::Code::DataLoss,
        PortError::Rejected {
            reason:
                Rejection::ResourceExhausted
                | Rejection::DiskShortage
                | Rejection::AttemptScratchQuota { .. },
            ..
        } => return store_error_status(cause),
        PortError::Rejected {
            reason: Rejection::PolicyDenied | Rejection::PrincipalRevoked | Rejection::InvalidProof,
            ..
        } => rpc_proto::Code::PermissionDenied,
        _ => rpc_proto::Code::Unavailable,
    };
    rpc_status(code, "input blob acquisition failed")
}

fn attempt_kill_status(reason: proto::KillReason) -> rpc_proto::Status {
    let (code, message) = match reason {
        proto::KillReason::Cancelled => (rpc_proto::Code::Cancelled, "attempt cancelled"),
        proto::KillReason::DeadlineExceeded => (
            rpc_proto::Code::DeadlineExceeded,
            "attempt deadline exceeded",
        ),
        proto::KillReason::Timeout => (
            rpc_proto::Code::DeadlineExceeded,
            "action execution timed out",
        ),
        proto::KillReason::Memory => (
            rpc_proto::Code::ResourceExhausted,
            "action killed due to memory limit or pressure",
        ),
        proto::KillReason::DiskPressure => (
            rpc_proto::Code::ResourceExhausted,
            "action killed due to worker disk pressure",
        ),
        proto::KillReason::DiskLimit => (
            rpc_proto::Code::ResourceExhausted,
            "action exceeded soft disk ceiling",
        ),
        proto::KillReason::Unspecified => (rpc_proto::Code::Aborted, "attempt terminated"),
    };
    rpc_status(code, message)
}

fn captured_for_upload(output: crate::worker_runner::CapturedOutput) -> UploadCapturedOutput {
    match output {
        crate::worker_runner::CapturedOutput::File(path) => UploadCapturedOutput::File(path),
        crate::worker_runner::CapturedOutput::Bytes(bytes) => {
            UploadCapturedOutput::Bytes(Bytes::from(bytes))
        }
    }
}

fn build_session_config(spec: &WorkerRuntimeSpec, max_inflight: u32) -> SessionConfig {
    let cpu_physical = spec
        .properties
        .capacity(property::CPU_MILLICORES)
        .unwrap_or(0);
    let cpu_millicores = cpu_physical;
    let memory_bytes = spec.memory_pool.as_ref().map_or_else(
        || {
            spec.properties
                .capacity(property::MEMORY_KB)
                .unwrap_or(0)
                .saturating_mul(1024)
        },
        |pool| pool.capacity.as_u64(),
    );
    let disk_bytes = spec
        .properties
        .capacity(property::DISK_KB)
        .unwrap_or(0)
        .saturating_mul(1024);

    let ceilings = &spec.properties.actions().resources;
    let ceiling_cpu = ceilings.cpu_count.map_or(cpu_physical, |count| {
        u64::from(count.get()).saturating_mul(property::MILLICORES_PER_CORE)
    });
    let ceiling_mem = ceilings.memory.map_or(memory_bytes, NonZeroBytes::as_u64);
    let ceiling_disk = ceilings.disk.map_or(disk_bytes, NonZeroBytes::as_u64);

    let properties: HashMap<String, String> = spec
        .properties
        .worker_properties()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    let environment = spec
        .properties
        .get(property::ACTION_ENVIRONMENT)
        .map(|identity| proto::ActionEnvironment {
            identity: identity.to_owned(),
        });
    let single_use = matches!(spec.lifetime, WorkerLifetime::SingleUse);

    let register = proto::Register {
        instance: spec.instance.as_str().to_owned(),
        fleet: spec.properties.name().to_owned(),
        gang_version: spec.gang_version.clone(),
        properties,
        capacity: Some(proto::Resources {
            cpu_millicores,
            memory_bytes,
            disk_bytes,
        }),
        ceilings: Some(proto::Resources {
            cpu_millicores: ceiling_cpu,
            memory_bytes: ceiling_mem,
            disk_bytes: ceiling_disk,
        }),
        max_inflight: if single_use { 1 } else { max_inflight },
        single_use,
        environment,
        retirement: spec.retirement_marker.is_some(),
        admission: None,
        instance_type: spec.instance_type.as_str().to_owned(),
    };

    let connect_timeout = NonZeroDuration::try_new(spec.worker.connect_timeout.get())
        .unwrap_or_else(|_| NonZeroDuration::from_secs(5));
    SessionConfig::new(register, connect_timeout, spec.max_message_size)
}

fn build_run_spec(
    spec: &WorkerRuntimeSpec,
    assign: &proto::Assign,
    attempt_id: &AttemptId,
    staged: &StagedAttempt,
) -> RunSpec {
    let command = staged.command();
    let argv = command.arguments.iter().map(OsString::from).collect();
    let environment = command
        .environment_variables
        .iter()
        .map(|var| (OsString::from(&var.name), OsString::from(&var.value)))
        .collect();
    let cpu_weight = CpuWeight::try_from(assign.cpu_weight).ok();
    let read_only_trees = staged
        .read_only_trees()
        .iter()
        .map(|tree| ReadOnlyBind {
            source: tree.source.clone(),
            target: tree.relative_target.clone(),
        })
        .collect();
    let (reserved_memory_bytes, reserved_disk_bytes) = assign
        .reservation
        .as_ref()
        .map_or((0, 0), |res| (res.memory_bytes, res.disk_bytes));
    let timeout = Some(effective_action_timeout(
        assign.timeout.as_ref(),
        spec.actions.timeout.get(),
    ));
    let attempt_deadline = assign
        .attempt_deadline
        .as_ref()
        .and_then(proto_timestamp_to_wall);

    RunSpec {
        attempt: attempt_id.clone(),
        entrypoint: spec.entrypoint.clone(),
        argv,
        work_directory: spec.work_directory.clone(),
        working_directory: PathBuf::from(&command.working_directory),
        environment,
        output_paths: declared_output_paths(command),
        platform: assign.platform.clone(),
        side_channel: SideChannelInputs {
            cpu_weight,
            read_only_trees,
        },
        reserved_memory_bytes,
        reserved_cpu_millicores: assign
            .reservation
            .as_ref()
            .map_or(0, |res| res.cpu_millicores),
        guaranteed: assign.guaranteed,
        priority: assign.priority,
        reserved_disk_bytes,
        timeout,
        attempt_deadline,
        kill_grace: spec.actions.kill_grace,
        max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
    }
}

fn effective_action_timeout(
    assign_timeout: Option<&prost_types::Duration>,
    max_timeout: Duration,
) -> Duration {
    assign_timeout
        .and_then(proto_duration_to_std)
        .filter(|d| !d.is_zero())
        .map_or(max_timeout, |d| d.min(max_timeout))
}

fn resolve_action_digest(assign: &proto::Assign) -> Result<Digest, rpc_proto::Status> {
    if let Some(proto_digest) = &assign.action_digest {
        return from_proto(proto_digest).map_err(|err| {
            rpc_status(
                rpc_proto::Code::InvalidArgument,
                format!("invalid action_digest: {err}"),
            )
        });
    }
    if let Some(action_bytes) = &assign.action {
        return Ok(Digest::from_bytes(action_bytes));
    }
    Err(rpc_status(
        rpc_proto::Code::InvalidArgument,
        "missing action_digest",
    ))
}

fn proto_duration_to_std(duration: &prost_types::Duration) -> Option<Duration> {
    if duration.seconds < 0 || duration.nanos < 0 {
        return None;
    }
    let secs = u64::try_from(duration.seconds).ok()?;
    let nanos = u32::try_from(duration.nanos).ok()?;
    Some(Duration::new(secs, nanos))
}

fn proto_timestamp_to_wall(timestamp: &prost_types::Timestamp) -> Option<Timestamp> {
    if timestamp.seconds < 0 || timestamp.nanos < 0 {
        return None;
    }
    let secs_ms = i128::from(timestamp.seconds).saturating_mul(1_000);
    let nanos_ms = i128::from(timestamp.nanos) / 1_000_000;
    let total_ms = u64::try_from(secs_ms.saturating_add(nanos_ms)).ok()?;
    Some(Timestamp::from_unix_millis(total_ms))
}

fn free_work_bytes(work_dir: &Path) -> u64 {
    gang_os::fs::space(work_dir).map_or(0, |space| space.available.get())
}

fn completed_status(attempt: String, status: rpc_proto::Status) -> proto::Completed {
    proto::Completed {
        attempt,
        outcome: Some(proto::completed::Outcome::Status(status)),
        input_fetch: None,
    }
}

fn rpc_status(code: rpc_proto::Code, message: impl Into<String>) -> rpc_proto::Status {
    rpc_proto::Status {
        code: code as i32,
        message: message.into(),
        details: Vec::new(),
    }
}

fn staging_error_status(error: &StagingError) -> rpc_proto::Status {
    if let StagingError::MissingBlobs { kind, digests } = error {
        return gang_reapi::missing_blobs_rpc_status(
            digests,
            format!("missing {} {kind} blob(s)", digests.len()),
        );
    }
    let code = match error {
        StagingError::InvalidAttemptId(_)
        | StagingError::MissingField { .. }
        | StagingError::InvalidDigest { .. }
        | StagingError::MalformedProto { .. }
        | StagingError::InvalidPath { .. }
        | StagingError::InvalidTree { .. } => rpc_proto::Code::InvalidArgument,
        StagingError::MissingBlobs { .. } => rpc_proto::Code::FailedPrecondition,
        StagingError::Cancelled => rpc_proto::Code::Cancelled,
        StagingError::Io { .. } => rpc_proto::Code::Unavailable,
        StagingError::Store(error) => return store_error_status(error),
    };
    rpc_status(code, gang_types::error_chain(error).to_string())
}

fn staging_timeout_status() -> rpc_proto::Status {
    rpc_status(rpc_proto::Code::Unavailable, "input staging timed out")
}

fn upload_timeout_status() -> rpc_proto::Status {
    rpc_status(rpc_proto::Code::Unavailable, "output upload timed out")
}

fn runner_error_status(error: &RunnerError) -> rpc_proto::Status {
    let code = match error {
        RunnerError::TooManyReadOnlyTrees { .. }
        | RunnerError::InvalidReadOnlyTree { .. }
        | RunnerError::InvalidWorkingDirectory { .. } => rpc_proto::Code::InvalidArgument,
        RunnerError::Io(_)
        | RunnerError::LimitsSetup { .. }
        | RunnerError::UsageRead { .. }
        | RunnerError::Wrapper { .. }
        | RunnerError::UnverifiedScope
        | RunnerError::ScopeBusy { .. }
        | RunnerError::Spawn { .. }
        | RunnerError::Wait { .. }
        | RunnerError::RetiringGroup => rpc_proto::Code::Unavailable,
    };
    rpc_status(code, gang_types::error_chain(error).to_string())
}

fn upload_error_status(error: &UploadError) -> rpc_proto::Status {
    let code = match error {
        UploadError::InvalidPath { .. }
        | UploadError::InvalidSymlinkTarget { .. }
        | UploadError::DigestConversion(_) => rpc_proto::Code::InvalidArgument,
        UploadError::OutputKindMismatch { .. } => rpc_proto::Code::FailedPrecondition,
        UploadError::Cancelled => rpc_proto::Code::Cancelled,
        UploadError::Io { .. } => rpc_proto::Code::Unavailable,
        UploadError::Store(error) => return store_error_status(error),
    };
    rpc_status(code, gang_types::error_chain(error).to_string())
}

fn store_error_status(error: &PortError) -> rpc_proto::Status {
    match error {
        PortError::Config(_) => rpc_status(rpc_proto::Code::FailedPrecondition, error.to_string()),
        PortError::Backend(_) => rpc_status(rpc_proto::Code::Unknown, error.to_string()),
        PortError::Rejected {
            reason: Rejection::DiskShortage,
            ..
        } => CapacityFailure::DiskShortage.status(),
        PortError::Rejected {
            reason: Rejection::AttemptScratchQuota { required_bytes },
            ..
        } => {
            let mut status = port_error_to_rpc_status(error);
            status
                .details
                .push(crate::any::pack(&proto::AttemptScratchQuota {
                    required_bytes: *required_bytes,
                }));
            status
        }
        _ => port_error_to_rpc_status(error),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use gang_cas::DownloadWindow;
    use std::collections::HashMap;
    use std::fs;
    use std::num::NonZeroUsize;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use futures::stream;
    use gang_clock::SystemClock;
    use gang_config::ActionsConfig;
    use gang_config::WorkerConfig;
    use gang_reapi::build::bazel::remote::execution::v2::action_cache_server::ActionCacheServer;
    use gang_reapi::build::bazel::remote::execution::v2::content_addressable_storage_server::ContentAddressableStorageServer;
    use gang_reapi::build::bazel::remote::execution::v2::{self as reapi};
    use gang_reapi::from_proto;
    use gang_reapi::google::bytestream::byte_stream_server::ByteStreamServer;
    use gang_reapi::leadingterm::gang::reapi::v1::ActionUsage as PublicActionUsage;
    use gang_reapi::leadingterm::gang::worker::v1 as proto;
    use gang_reapi::leadingterm::gang::worker::v1::controller_message::Kind as ControllerKind;
    use gang_reapi::leadingterm::gang::worker::v1::worker_message::Kind as WorkerKind;
    use gang_reapi::leadingterm::gang::worker::v1::worker_service_server::{
        WorkerService, WorkerServiceServer,
    };
    use gang_reapi::to_proto;
    use gang_testkit::{ChildTest, MemoryActionStore, MemoryContentStore, TestResult};
    use gang_types::Bytes as GangBytes;
    use gang_types::{
        ActionEnvironment, Digest, FleetActionPolicy, FleetName, FleetProperties, InstanceId, Isa,
        Resources, WorkerLifetime,
    };
    use prost::Message as _;
    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio::sync::{mpsc, oneshot};
    use tonic::Status;
    use tonic::transport::{Endpoint, Server};

    use super::*;
    use crate::{
        ActionCacheService, ByteStreamConfig, ByteStreamService, CasConfig, CasService,
        InflightBlobBudget, Inliner,
    };

    const WRITE_OUTPUT_CHILD: ChildTest = ChildTest::new("worker::tests::write_output_child");
    const SLEEP_FOREVER_CHILD: ChildTest = ChildTest::new("worker::tests::sleep_forever_child");
    const KILL_CONTRACT_CHILD: ChildTest = ChildTest::new("worker::tests::kill_contract_child");

    #[test]
    fn unavailable_input_store_produces_unavailable_completion() {
        let error = StagingError::Store(PortError::unavailable("remote CAS unavailable"));
        assert_eq!(
            staging_error_status(&error).code,
            rpc_proto::Code::Unavailable as i32
        );
    }

    #[test]
    fn misconfigured_stores_produce_failed_precondition_completions() {
        let staging = StagingError::Store(PortError::config("invalid cache configuration"));
        let upload = UploadError::Store(PortError::config("invalid cache configuration"));
        assert_eq!(
            staging_error_status(&staging).code,
            rpc_proto::Code::FailedPrecondition as i32
        );
        assert_eq!(
            upload_error_status(&upload).code,
            rpc_proto::Code::FailedPrecondition as i32
        );
    }

    #[test]
    fn store_backend_failures_produce_unknown_completions() {
        let staging = StagingError::Store(PortError::backend("missing attempt reservation"));
        let upload = UploadError::Store(PortError::backend("invalid backend state"));
        assert_eq!(
            staging_error_status(&staging).code,
            rpc_proto::Code::Unknown as i32
        );
        assert_eq!(
            upload_error_status(&upload).code,
            rpc_proto::Code::Unknown as i32
        );
    }

    #[test]
    fn staging_io_failure_produces_unavailable_completion() {
        let error = StagingError::Io {
            path: "/test/sandbox/input".into(),
            source: std::io::ErrorKind::WouldBlock.into(),
        };
        assert_eq!(
            staging_error_status(&error).code,
            rpc_proto::Code::Unavailable as i32
        );
    }

    #[test]
    fn upload_io_failure_produces_unavailable_completion() {
        let error = UploadError::Io {
            path: "/test/sandbox/output".into(),
            source: std::io::ErrorKind::Interrupted.into(),
        };
        assert_eq!(
            upload_error_status(&error).code,
            rpc_proto::Code::Unavailable as i32
        );
    }

    #[test]
    fn runner_infrastructure_failures_produce_unavailable_completions() {
        let errors = [
            RunnerError::LimitsSetup {
                cause: "setup failed".into(),
            },
            RunnerError::UsageRead {
                cause: "usage unavailable".into(),
            },
            RunnerError::Wrapper {
                cause: "no sandbox result".into(),
            },
            RunnerError::UnverifiedScope,
            RunnerError::ScopeBusy {
                scope: "/test/actions/123-456-0".into(),
                timeout: Duration::from_secs(10),
            },
            RunnerError::Io(gang_os::PathIo::new(
                "prepare sandbox",
                Path::new("/test/sandbox"),
                std::io::ErrorKind::WouldBlock.into(),
            )),
            RunnerError::Spawn {
                entrypoint: "/test/gang-exec".into(),
                source: std::io::ErrorKind::WouldBlock.into(),
            },
            RunnerError::Wait {
                entrypoint: "/test/gang-exec".into(),
                source: std::io::ErrorKind::Interrupted.into(),
            },
            RunnerError::RetiringGroup,
        ];
        for error in &errors {
            assert_eq!(
                runner_error_status(error).code,
                rpc_proto::Code::Unavailable as i32
            );
        }
    }

    #[test]
    fn unavailable_output_store_produces_unavailable_completion() {
        let error = UploadError::Store(PortError::unavailable("remote CAS unavailable"));
        assert_eq!(
            upload_error_status(&error).code,
            rpc_proto::Code::Unavailable as i32
        );
    }

    #[test]
    fn output_store_capacity_rejection_produces_resource_exhausted_completion() {
        let error = UploadError::Store(PortError::refused(gang_spi::Rejection::ResourceExhausted));
        assert_eq!(
            upload_error_status(&error).code,
            rpc_proto::Code::ResourceExhausted as i32
        );
    }

    #[test]
    fn evacuation_confirmation_requires_current_epoch_and_matching_signal() {
        let spot = gang_spi::WorkerEvacuation::SpotInterruption;
        let confirmation = proto::EvacuationConfirmed {
            reason: proto::EvacuationReason::SpotInterruption as i32,
            epoch: 7,
        };
        assert_eq!(
            confirmed_evacuation(Some(7), confirmation, Some(spot)),
            Some(proto::EvacuationReason::SpotInterruption)
        );
        assert_eq!(
            confirmed_evacuation(Some(8), confirmation, Some(spot)),
            None
        );
        assert_eq!(confirmed_evacuation(None, confirmation, Some(spot)), None);
        assert_eq!(confirmed_evacuation(Some(7), confirmation, None), None);
    }

    #[test]
    fn staging_distinguishes_attempt_scratch_growth_from_volume_shortage() {
        use gang_scheduler::{CompletionStatus, WorkerFailure, WorkerFailureCode};

        use crate::worker_service::decode_worker_status;

        let overflow = StagingError::Store(PortError::refused(Rejection::AttemptScratchQuota {
            required_bytes: 2048,
        }));
        let shortage = StagingError::Store(PortError::refused(Rejection::DiskShortage));
        assert_eq!(
            decode_worker_status(staging_error_status(&overflow)),
            CompletionStatus::ScratchQuota(NonZeroBytes::kib(2))
        );
        assert!(matches!(
            decode_worker_status(staging_error_status(&shortage)),
            CompletionStatus::Failed(WorkerFailure {
                code: WorkerFailureCode::DiskShortage,
                ..
            })
        ));
    }

    #[test]
    fn staging_timeout_is_not_an_action_deadline() {
        assert_eq!(
            staging_timeout_status().code,
            rpc_proto::Code::Unavailable as i32
        );
        assert_eq!(
            attempt_kill_status(proto::KillReason::Timeout).code,
            rpc_proto::Code::DeadlineExceeded as i32
        );
    }

    #[test]
    fn upload_timeout_is_not_an_action_deadline() {
        assert_eq!(
            upload_timeout_status().code,
            rpc_proto::Code::Unavailable as i32
        );
    }

    #[ignore = "child test helper producing an output file and stdout"]
    #[test]
    fn write_output_child() -> Result<(), Box<dyn std::error::Error>> {
        fs::write("result.txt", b"hello-from-worker")?;
        println!("child-stdout-line");
        if let Ok(count) = std::env::var("STDERR_BYTES") {
            use std::io::Write as _;
            let count: usize = count.parse()?;
            std::io::stderr().lock().write_all(&vec![b'x'; count])?;
        }
        let path = PathBuf::from(
            std::env::var_os(gang_spi::SIDE_CHANNEL_FILE_ENV).ok_or("missing report path")?,
        );
        let pool_file = path.with_file_name(gang_spi::CGROUP_POOL_FILE);
        if pool_file.try_exists()? {
            let pool = PathBuf::from(fs::read_to_string(pool_file)?);
            let scope = pool.join(format!("{}-123-0", std::process::id()));
            fs::write(
                path.with_file_name(crate::worker_sampling::REPORT_CGROUP_FILE),
                scope.as_os_str().as_encoded_bytes(),
            )?;
        }
        let usage = match std::env::var("TEST_ACTION_USAGE").as_deref() {
            Ok("with-peak") => Some(gang_spi::ActionUsage {
                cpu_time: Duration::new(2, 123_456_789),
                peak_memory: Some(GangBytes::new(123_457)),
                oom_kills: Some(0),
            }),
            Ok("without-peak") => Some(gang_spi::ActionUsage {
                cpu_time: Duration::new(2, 123_456_789),
                peak_memory: None,
                oom_kills: None,
            }),
            _ => None,
        };
        let report =
            gang_spi::ActionReport::new(gang_spi::ReportedAction::ActionExited { code: 0 }, usage);
        fs::write(path, report.encode()?)?;
        WRITE_OUTPUT_CHILD.complete();
        Ok(())
    }

    #[ignore = "child test helper sleeping until killed"]
    #[test]
    fn sleep_forever_child() -> Result<(), Box<dyn std::error::Error>> {
        if let Ok(marker) = std::env::var("STARTED_MARKER_FILE") {
            fs::write(marker, b"started")?;
        }
        if let Ok(address) = std::env::var("STARTED_SOCKET_ADDR") {
            use std::io::Write as _;
            std::net::TcpStream::connect(address)?.write_all(&std::process::id().to_le_bytes())?;
        }
        std::thread::sleep(Duration::from_mins(1));
        SLEEP_FOREVER_CHILD.complete();
        Ok(())
    }

    #[ignore = "child test helper waiting on a local socket until released or killed"]
    #[test]
    fn kill_contract_child() -> Result<(), Box<dyn std::error::Error>> {
        use std::io::{Read as _, Write as _};

        let address = std::env::var("CONTROL_SOCKET_ADDR")?;
        let mut stream = std::net::TcpStream::connect(address)?;
        stream.write_all(b"r")?;
        let mut byte = [0_u8; 1];
        let _ = stream.read(&mut byte)?;
        let path = PathBuf::from(
            std::env::var_os(gang_spi::SIDE_CHANNEL_FILE_ENV).ok_or("missing report path")?,
        );
        let report =
            gang_spi::ActionReport::new(gang_spi::ReportedAction::ActionExited { code: 0 }, None);
        fs::write(path, report.encode()?)?;
        KILL_CONTRACT_CHILD.complete();
        Ok(())
    }

    struct MockSession {
        inbound_rx: mpsc::Receiver<proto::WorkerMessage>,
        outbound_tx: mpsc::Sender<Result<proto::ControllerMessage, Status>>,
    }

    #[derive(Clone)]
    struct MockController {
        sessions: mpsc::Sender<MockSession>,
    }

    impl MockController {
        fn new() -> (Self, mpsc::Receiver<MockSession>) {
            let (sessions, rx) = mpsc::channel(8);
            (Self { sessions }, rx)
        }
    }

    type MockStream = Pin<
        Box<dyn futures::Stream<Item = Result<proto::ControllerMessage, Status>> + Send + 'static>,
    >;

    #[tonic::async_trait]
    impl WorkerService for MockController {
        type ConnectStream = MockStream;

        async fn connect(
            &self,
            request: tonic::Request<tonic::Streaming<proto::WorkerMessage>>,
        ) -> Result<tonic::Response<Self::ConnectStream>, Status> {
            let mut incoming = request.into_inner();
            let (in_tx, in_rx) = mpsc::channel(64);
            tokio::spawn(async move {
                while let Ok(Some(msg)) = incoming.message().await {
                    if in_tx.send(msg).await.is_err() {
                        break;
                    }
                }
            });
            let (out_tx, out_rx) = mpsc::channel(64);
            self.sessions
                .send(MockSession {
                    inbound_rx: in_rx,
                    outbound_tx: out_tx,
                })
                .await
                .map_err(|_| Status::unavailable("mock controller closed"))?;
            let out_stream = stream::unfold(out_rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            });
            Ok(tonic::Response::new(Box::pin(out_stream)))
        }
    }

    async fn spawn_mock_server(
        controller: MockController,
        cas_stores: Option<(Arc<MemoryContentStore>, Arc<MemoryActionStore>)>,
    ) -> TestResult<(std::net::SocketAddr, JoinHandle<()>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let incoming = stream::unfold(listener, |listener| async move {
            let (stream, _) = listener.accept().await.ok()?;
            Some((Ok::<_, std::io::Error>(stream), listener))
        });

        let handle = tokio::spawn(async move {
            let builder = Server::builder().add_service(WorkerServiceServer::new(controller));
            if let Some((content, ac)) = cas_stores {
                let budget = InflightBlobBudget::new(NonZeroBytes::mib(64));
                let cas =
                    CasService::new(Arc::clone(&content), budget.clone(), CasConfig::default());
                let bytestream = ByteStreamService::new(
                    Arc::clone(&content),
                    Arc::new(gang_testkit::MemoryUploadSessionStore::default()),
                    budget.clone(),
                    ByteStreamConfig::default(),
                );
                let inliner = Inliner::new(
                    content,
                    budget,
                    4 * 1024 * 1024,
                    Arc::new(SystemClock::new()),
                    &opentelemetry::global::meter("gang.action_cache"),
                );
                let action_cache = ActionCacheService::new(ac, inliner);
                let _ = builder
                    .add_service(ContentAddressableStorageServer::new(cas))
                    .add_service(ByteStreamServer::new(bytestream))
                    .add_service(ActionCacheServer::new(action_cache))
                    .serve_with_incoming(incoming)
                    .await;
            } else {
                let _ = builder.serve_with_incoming(incoming).await;
            }
        });
        Ok((addr, handle))
    }

    fn endpoint_connector(addr: std::net::SocketAddr) -> impl SessionConnector {
        let uri = format!("http://{addr}");
        move || {
            let uri = uri.clone();
            async move {
                let endpoint = Endpoint::from_shared(uri)
                    .map_err(|err| ConnectError::Transient(Box::new(err)))?;
                let relay = endpoint.clone().connect_lazy();
                let channel = endpoint
                    .connect()
                    .await
                    .map_err(|err| ConnectError::from_transport(Box::new(err)))?;
                Ok(ConnectedChannel {
                    channel,
                    revoked: None,
                    relay: Some(relay),
                })
            }
        }
    }

    pub(crate) fn test_spec(
        root: &Path,
        lifetime: WorkerLifetime,
        with_trees: bool,
    ) -> TestResult<WorkerRuntimeSpec> {
        let fleet = FleetName::try_new("test-fleet")?;
        let env: ActionEnvironment = "host:test".parse()?;
        let properties = FleetProperties::new(
            &fleet,
            Isa::X86_64,
            &"none",
            &env,
            Resources {
                vcpus: 4,
                memory: GangBytes::gib(8),
                disk: GangBytes::gib(16),
            },
            &FleetActionPolicy::default(),
            [],
        );
        let worker = WorkerConfig {
            connect_timeout: gang_config::WholeSeconds::from_units(2),
            graveyard_workers: NonZeroUsize::new(2).expect("2 is non-zero"),
            ..WorkerConfig::default()
        };

        Ok(WorkerRuntimeSpec {
            actions: Arc::new(ActionsConfig::default()),
            worker,
            dedicated_tasks: 0,
            memory_pool: None,
            instance: InstanceId::try_new("inst-e5")?,
            instance_type: gang_types::InstanceType::LOCAL,
            properties,
            lifetime,
            work_directory: root.join("work"),
            retirement_marker: None,
            evacuation: None,
            fast_cas_directory: root.join("cas"),
            fast_cas_budget: GangBytes::mib(32),
            input_trees: gang_config::InputTrees::Bind,
            admission_metrics: ResidentAdmissionMetrics::default(),
            trees_directory: with_trees.then(|| root.join("trees")),
            entrypoint: std::env::current_exe()?,
            instance_name: String::new(),
            gang_version: "0.3.9".to_owned(),
            max_message_size: DEFAULT_WORKER_MAX_MESSAGE_SIZE,
            remote_compression: Compression::Identity,
        })
    }

    #[test]
    fn worker_registers_physical_cpu_capacity() -> TestResult {
        let spec = test_spec(Path::new("/tmp"), WorkerLifetime::LongLived, false)?;
        let config = build_session_config(&spec, 0);
        assert_eq!(
            config.register.capacity.expect("capacity").cpu_millicores,
            4_000
        );
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn lazy_registration_advertises_cpu_or_descriptor_capacity() -> TestResult {
        let mut spec = test_spec(Path::new("/tmp"), WorkerLifetime::LongLived, false)?;
        spec.input_trees = gang_config::InputTrees::Lazy;
        let open_files = u64::try_from(spec.worker.max_open_files.get())?;
        for (limit, expected_slots) in [(open_files, 4), (64 + 3 * 16 * 8, 3)] {
            let slots = super::worker_lease_slots(&spec, Some(limit))?;
            let config = build_session_config(&spec, slots.max_inflight());
            assert_eq!(config.register.max_inflight, expected_slots);
        }
        Ok(())
    }

    fn registered_frame(worker_id: &str) -> proto::ControllerMessage {
        registered_frame_advertising(worker_id, 0)
    }

    fn registered_frame_advertising(
        worker_id: &str,
        small_blob_max_bytes: u64,
    ) -> proto::ControllerMessage {
        proto::ControllerMessage {
            kind: Some(ControllerKind::Registered(proto::Registered {
                worker_id: worker_id.to_owned(),
                leader_epoch: None,
                small_blob_max_bytes,
                tree_resolve_max_bytes: 0,
                keepalive_interval: Some(prost_types::Duration {
                    seconds: 30,
                    nanos: 0,
                }),
            })),
        }
    }

    async fn seed_action_in_store(
        store: &MemoryContentStore,
        child: ChildTest,
        extra_env: Vec<reapi::command::EnvironmentVariable>,
        outputs: Vec<String>,
        input_files: Vec<(String, Bytes)>,
    ) -> TestResult<(Digest, Bytes, Bytes)> {
        let mut dir_files = Vec::new();
        for (name, content) in input_files {
            let digest = Digest::from_bytes(&content);
            store.write(digest, BlobStream::from_bytes(content)).await?;
            dir_files.push(reapi::FileNode {
                name,
                digest: Some(to_proto(&digest)?),
                is_executable: false,
                node_properties: None,
            });
        }
        dir_files.sort_by(|a, b| a.name.cmp(&b.name));
        let root_dir = reapi::Directory {
            files: dir_files,
            ..Default::default()
        };
        let root_bytes = Bytes::from(root_dir.encode_to_vec());
        let root_digest = Digest::from_bytes(&root_bytes);
        store
            .write(root_digest, BlobStream::from_bytes(root_bytes))
            .await?;

        let command = reapi::Command {
            arguments: child.arguments().into_iter().map(str::to_owned).collect(),
            environment_variables: extra_env,
            output_paths: outputs,
            ..Default::default()
        };
        let cmd_bytes = Bytes::from(command.encode_to_vec());
        let cmd_digest = Digest::from_bytes(&cmd_bytes);
        store
            .write(cmd_digest, BlobStream::from_bytes(cmd_bytes.clone()))
            .await?;

        let action = reapi::Action {
            command_digest: Some(to_proto(&cmd_digest)?),
            input_root_digest: Some(to_proto(&root_digest)?),
            ..Default::default()
        };
        let action_bytes = Bytes::from(action.encode_to_vec());
        let action_digest = Digest::from_bytes(&action_bytes);
        store
            .write(action_digest, BlobStream::from_bytes(action_bytes.clone()))
            .await?;
        Ok((action_digest, action_bytes, cmd_bytes))
    }

    fn assign_frame(
        attempt: &str,
        action_digest: Digest,
        action_bytes: Option<Bytes>,
        command_bytes: Option<Bytes>,
        disk_bytes: u64,
    ) -> TestResult<proto::ControllerMessage> {
        Ok(proto::ControllerMessage {
            kind: Some(ControllerKind::Assign(proto::Assign {
                attempt: attempt.to_owned(),
                operation: format!("operations/{attempt}"),
                action_digest: Some(to_proto(&action_digest)?),
                action: action_bytes,
                command: command_bytes,
                platform: HashMap::new(),
                reservation: Some(proto::Resources {
                    cpu_millicores: 1000,
                    memory_bytes: 64 << 20,
                    disk_bytes,
                }),
                attempt_deadline: None,
                timeout: Some(prost_types::Duration {
                    seconds: 15,
                    nanos: 0,
                }),
                target: "//pkg:test".to_owned(),
                mnemonic: "Test".to_owned(),
                skip_cache_lookup: false,
                do_not_cache: false,
                cpu_weight: 100,
                assign_seq: 1,
                guaranteed: false,
                priority: None,
            })),
        })
    }

    async fn next_non_keepalive(
        rx: &mut mpsc::Receiver<proto::WorkerMessage>,
    ) -> TestResult<WorkerKind> {
        while let Some(msg) = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await? {
            if let Some(kind) = msg.kind
                && !matches!(kind, WorkerKind::KeepAlive(_))
            {
                return Ok(kind);
            }
        }
        Err("worker inbound stream ended unexpectedly".into())
    }

    /// Runs `future` on a runtime while no test forks a child: the worker locks it takes and drops
    /// must not outlive their worker in a child's copy of the descriptor (`fork_gate`).
    fn run_locking<F>(future: F) -> TestResult
    where
        F: Future<Output = TestResult>,
    {
        let _lock_user = gang_testkit::fork_gate::lock_user();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        runtime.block_on(future)
    }

    fn run_gated<F>(future: F) -> TestResult
    where
        F: Future<Output = TestResult>,
    {
        let _spawn = gang_testkit::fork_gate::spawner();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        runtime.block_on(future)
    }

    pub(crate) fn spawn_direct_worker<C: ContentStore>(
        spec: WorkerRuntimeSpec,
        content: Arc<C>,
        actions: Arc<MemoryActionStore>,
        addr: std::net::SocketAddr,
        stop_rx: oneshot::Receiver<()>,
    ) -> JoinHandle<Result<(), WorkerError>> {
        tokio::spawn(async move {
            let worker = Worker::open(spec, SystemClock::new(), None).await?;
            let worker = worker
                .run(
                    WorkerStores::Direct { content, actions },
                    endpoint_connector(addr),
                    async move {
                        let _ = stop_rx.await;
                    },
                )
                .await?;
            worker.close().await;
            Ok(())
        })
    }

    async fn expect_register_and_ack(
        sessions: &mut mpsc::Receiver<MockSession>,
        worker_id: &str,
    ) -> TestResult<(MockSession, proto::Register)> {
        expect_register_and_ack_advertising(sessions, worker_id, 0).await
    }

    async fn expect_register_and_ack_advertising(
        sessions: &mut mpsc::Receiver<MockSession>,
        worker_id: &str,
        small_blob_max_bytes: u64,
    ) -> TestResult<(MockSession, proto::Register)> {
        let mut session = tokio::time::timeout(Duration::from_secs(5), sessions.recv())
            .await?
            .ok_or("missing session")?;
        let WorkerKind::Register(reg) = next_non_keepalive(&mut session.inbound_rx).await? else {
            return Err("expected Register".into());
        };
        session
            .outbound_tx
            .send(Ok(registered_frame_advertising(
                worker_id,
                small_blob_max_bytes,
            )))
            .await?;
        Ok((session, reg))
    }

    async fn expect_accept_and_executed(
        rx: &mut mpsc::Receiver<proto::WorkerMessage>,
        attempt_id: &str,
    ) -> TestResult {
        let WorkerKind::Accept(accept) = next_non_keepalive(rx).await? else {
            return Err("expected Accept".into());
        };
        assert_eq!(accept.attempt, attempt_id);

        let WorkerKind::Executed(executed) = next_non_keepalive(rx).await? else {
            return Err("expected Executed before Completed".into());
        };
        assert_eq!(executed.attempt, attempt_id);
        assert_eq!(executed.exit_code, 0);
        assert!(executed.kill.is_none());
        Ok(())
    }

    async fn expect_accept_executed_completed(
        rx: &mut mpsc::Receiver<proto::WorkerMessage>,
        attempt_id: &str,
    ) -> TestResult<reapi::ActionResult> {
        expect_accept_and_executed(rx, attempt_id).await?;
        let WorkerKind::Completed(completed) = next_non_keepalive(rx).await? else {
            return Err("expected Completed".into());
        };
        assert_eq!(completed.attempt, attempt_id);
        let Some(proto::completed::Outcome::Result(action_result)) = completed.outcome else {
            return Err("expected ActionResult".into());
        };
        Ok(action_result)
    }

    fn assert_action_usage(
        result: &reapi::ActionResult,
        measurement: &str,
        expected: Option<(Option<u64>, Option<u64>)>,
    ) -> TestResult {
        let metadata = result
            .execution_metadata
            .as_ref()
            .ok_or("missing execution metadata")?;
        if let Some((peak_memory_bytes, oom_kills)) = expected {
            assert_eq!(
                metadata.auxiliary_metadata.len(),
                1,
                "{measurement} must carry one usage entry"
            );
            let usage = &metadata.auxiliary_metadata[0];
            assert_eq!(
                usage.type_url,
                "type.googleapis.com/leadingterm.gang.reapi.v1.ActionUsage"
            );
            assert_eq!(
                PublicActionUsage::decode(usage.value.as_slice())?,
                PublicActionUsage {
                    cpu_time: Some(prost_types::Duration {
                        seconds: 2,
                        nanos: 123_456_789
                    }),
                    peak_memory_bytes,
                    oom_kills,
                }
            );
        } else {
            assert!(metadata.auxiliary_metadata.is_empty());
        }
        Ok(())
    }

    async fn assert_output_and_cached(
        content: &MemoryContentStore,
        actions: &MemoryActionStore,
        action_digest: Digest,
        action_result: &reapi::ActionResult,
    ) -> TestResult {
        let out_digest = from_proto(
            action_result.output_files[0]
                .digest
                .as_ref()
                .ok_or("missing output digest")?,
        )?;
        assert_eq!(
            content.get_bytes(out_digest),
            Some(Bytes::from_static(b"hello-from-worker"))
        );
        let cached = actions
            .get(action_digest)
            .await?
            .ok_or("expected ActionResult in MemoryActionStore")?;
        assert_eq!(reapi::ActionResult::decode(cached)?, *action_result);
        Ok(())
    }

    #[derive(Debug, Default)]
    struct BlockedOutputStore {
        inner: MemoryContentStore,
        entered: Notify,
        cancelled: Notify,
        release: Notify,
    }

    struct UploadCancellation<'a>(&'a Notify);

    impl Drop for UploadCancellation<'_> {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    impl ContentStore for BlockedOutputStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            self.inner.read(digest, range).await
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            if digest != Digest::from_bytes(b"hello-from-worker") {
                return self.inner.write(digest, body).await;
            }
            let _cancel = UploadCancellation(&self.cancelled);
            self.entered.notify_one();
            self.release.notified().await;
            self.inner.write(digest, body).await
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    struct UploadAttempt {
        spec: WorkerRuntimeSpec,
        content: Arc<BlockedOutputStore>,
        actions: Arc<MemoryActionStore>,
        sessions: mpsc::Receiver<MockSession>,
        session: MockSession,
        worker: JoinHandle<Result<(), WorkerError>>,
        server: JoinHandle<()>,
        stop: oneshot::Sender<()>,
        attempt: &'static str,
        executing_attempts: Arc<AtomicUsize>,
        active_kills: Arc<Mutex<HashMap<String, KillTrigger>>>,
    }

    async fn start_blocked_upload(root: &Path) -> TestResult<UploadAttempt> {
        let spec = test_spec(root, WorkerLifetime::LongLived, false)?;
        let content = Arc::new(BlockedOutputStore::default());
        let actions = Arc::new(MemoryActionStore::new());
        let (digest, action, command) = seed_action_in_store(
            &content.inner,
            WRITE_OUTPUT_CHILD,
            Vec::new(),
            vec!["result.txt".to_owned()],
            Vec::new(),
        )
        .await?;
        let (controller, mut sessions) = MockController::new();
        let (addr, server) = spawn_mock_server(controller, None).await?;
        let (stop, stop_rx) = oneshot::channel();
        let worker_instance = Worker::open(spec.clone(), SystemClock::new(), None).await?;
        let generation = worker_instance.prepare_generation(WorkerStores::Direct {
            content: Arc::clone(&content),
            actions: Arc::clone(&actions),
        });
        let executing_attempts = Arc::clone(&generation.runtime.executing_attempts);
        let active_kills = Arc::clone(&generation.runtime.active_kills);
        let worker = tokio::spawn(async move {
            let worker_instance = worker_instance
                .run_generation(generation, endpoint_connector(addr), async move {
                    let _ = stop_rx.await;
                })
                .await?;
            worker_instance.close().await;
            Ok(())
        });
        let (mut session, _) = expect_register_and_ack(
            &mut sessions,
            "inst-e5-00000000-0000-4000-8000-000000000024",
        )
        .await?;
        let attempt = "00000000-0000-4000-8000-000000000890";
        session
            .outbound_tx
            .send(Ok(assign_frame(
                attempt,
                digest,
                Some(action),
                Some(command),
                128,
            )?))
            .await?;
        assert!(matches!(
            next_non_keepalive(&mut session.inbound_rx).await?,
            WorkerKind::Accept(_)
        ));
        let WorkerKind::Executed(executed) = next_non_keepalive(&mut session.inbound_rx).await?
        else {
            return Err("expected Executed before blocked upload".into());
        };
        assert_eq!(executed.exit_code, 0);
        tokio::time::timeout(Duration::from_secs(5), content.entered.notified()).await?;
        assert!(spec.work_directory.join(attempt).exists());
        Ok(UploadAttempt {
            spec,
            content,
            actions,
            sessions,
            session,
            worker,
            server,
            stop,
            attempt,
            executing_attempts,
            active_kills,
        })
    }

    fn cordoning_action_pool(root: &Path) -> std::io::Result<ActionMemoryPool> {
        let cgroup = root.join("actions");
        fs::create_dir(&cgroup)?;
        Ok(ActionMemoryPool {
            cgroup,
            capacity: NonZeroBytes::gib(1),
            cleanup: gang_spi::CgroupCleanup {
                max_retries: 0,
                cordon_limit: std::num::NonZeroU16::MIN,
                ..gang_spi::CgroupCleanup::default()
            },
            removal_timeout: Duration::ZERO,
            removal_poll: gang_types::NonZeroDuration::from_millis(1),
            task_scopes: None,
        })
    }

    #[test]
    fn cleanup_cordon_declines_new_work_and_exits_after_active_attempt() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let mut spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
            let action_pool = cordoning_action_pool(&root)?;
            spec.memory_pool = Some(action_pool.clone());
            let content = Arc::new(BlockedOutputStore::default());
            let (digest, action, command) = seed_action_in_store(
                &content.inner,
                WRITE_OUTPUT_CHILD,
                Vec::new(),
                vec!["result.txt".to_owned()],
                Vec::new(),
            )
            .await?;
            let opened = Worker::open(spec.clone(), SystemClock::new(), None).await?;
            let generation = opened.prepare_generation(WorkerStores::Direct {
                content: Arc::clone(&content),
                actions: Arc::new(MemoryActionStore::new()),
            });
            let graveyard = generation.runtime.graveyard.clone();
            let (events, events_rx) = mpsc::channel(8);
            let worker = tokio::spawn(drive_with_test_sessions(opened, generation, events_rx));
            let mut old_rx =
                register_test_session(&events, "inst-e5-00000000-0000-4000-8000-000000000024")
                    .await?;
            let attempt = "00000000-0000-4000-8000-000000000890";
            let assign = |attempt| -> TestResult<SessionEvent> {
                let frame = assign_frame(
                    attempt,
                    digest,
                    Some(action.clone()),
                    Some(command.clone()),
                    128,
                )?;
                let Some(ControllerKind::Assign(assign)) = frame.kind else {
                    return Err("expected assignment".into());
                };
                Ok(SessionEvent::Assign(Box::new(assign)))
            };
            events.send(assign(attempt)?).await?;
            expect_accept_and_executed(&mut old_rx, attempt).await?;
            tokio::time::timeout(Duration::from_secs(5), content.entered.notified()).await?;

            let scope = action_pool.cgroup.join("123-456-0");
            fs::create_dir(&scope)?;
            fs::write(scope.join("still-busy"), b"unreclaimable")?;
            assert!(
                graveyard
                    .begin_cgroup_retirement(&action_pool, scope)
                    .finish(&SystemClock::new())
                    .await
                    .is_err()
            );
            assert!(matches!(
                next_non_keepalive(&mut old_rx).await?,
                WorkerKind::GoingAway(_)
            ));

            let mut new_rx =
                register_test_session(&events, "inst-e5-00000000-0000-4000-8000-000000000025")
                    .await?;
            assert!(matches!(
                next_non_keepalive(&mut new_rx).await?,
                WorkerKind::GoingAway(_)
            ));
            let rejected = "00000000-0000-4000-8000-000000000891";
            events.send(assign(rejected)?).await?;
            let WorkerKind::Decline(decline) = next_non_keepalive(&mut new_rx).await? else {
                return Err("expected decline while cordoned".into());
            };
            assert_eq!(decline.attempt, rejected);
            assert_eq!(decline.reason, i32::from(proto::DeclineReason::Draining));
            assert!(!worker.is_finished());

            content.release.notify_one();
            let WorkerKind::Completed(completed) = next_non_keepalive(&mut old_rx).await? else {
                return Err("the original attempt did not finish".into());
            };
            assert_eq!(completed.attempt, attempt);
            assert!(matches!(
                completed.outcome,
                Some(proto::completed::Outcome::Result(_))
            ));
            let result = tokio::time::timeout(Duration::from_secs(5), worker).await??;
            assert!(
                matches!(result, Err(WorkerError::CgroupCleanupExhausted)),
                "{result:?}"
            );
            Ok(())
        })
    }

    async fn drive_with_test_sessions(
        mut worker: Worker<SystemClock>,
        generation: GenerationRuntime<BlockedOutputStore, MemoryActionStore, SystemClock>,
        events_rx: mpsc::Receiver<SessionEvent>,
    ) -> Result<(), WorkerError> {
        let session_stop = Arc::new(Notify::new());
        let sampler_stop = Arc::new(Notify::new());
        let session_wait = Arc::clone(&session_stop);
        let sampler_wait = Arc::clone(&sampler_stop);
        let session = AbortOnDrop(tokio::spawn(async move {
            session_wait.notified().await;
            Ok(())
        }));
        let sampler = AbortOnDrop(tokio::spawn(async move { sampler_wait.notified().await }));
        let result = drive_worker_loop(
            &generation.runtime,
            &mut worker.retirement,
            generation.admission,
            events_rx,
            &session_stop,
            session,
            &sampler_stop,
            sampler,
            std::future::pending(),
        )
        .await;
        drain_generation_caches(&generation.runtime).await;
        drop(generation.runtime);
        worker.close().await;
        result
    }

    async fn register_test_session(
        events: &mpsc::Sender<SessionEvent>,
        worker_id: &str,
    ) -> TestResult<mpsc::Receiver<proto::WorkerMessage>> {
        let (outbound, inbound) = mpsc::channel(8);
        let worker_id = WorkerId::try_new(worker_id)?;
        events
            .send(SessionEvent::Registered {
                generation_id: worker_id.clone(),
                worker_id,
                leader_epoch: None,
                small_blob_max_bytes: 0,
                tree_resolve_max_bytes: 0,
                outbound: SessionOutbound::new(outbound),
                keepalive_interval: Duration::from_secs(1),
            })
            .await?;
        Ok(inbound)
    }

    #[test]
    fn upload_does_not_trigger_cpu_pressure_decline() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let upload = start_blocked_upload(&tmp.path().canonicalize()?).await?;
            assert!(upload.active_kills.lock().contains_key(upload.attempt));
            assert!(!cpu_pressure_decline(true, &upload.executing_attempts));
            let _ = upload.stop.send(());
            tokio::time::timeout(Duration::from_secs(5), upload.worker).await???;
            upload.server.abort();
            Ok(())
        })
    }

    #[tokio::test]
    async fn already_killed_attempt_does_not_start_staging() -> TestResult {
        let tmp = TempDir::new()?;
        let spec = test_spec(
            &tmp.path().canonicalize()?,
            WorkerLifetime::LongLived,
            false,
        )?;
        let worker = Worker::open(spec.clone(), SystemClock::new(), None).await?;
        let prepared = worker.prepare_generation(WorkerStores::Direct {
            content: Arc::new(MemoryContentStore::new()),
            actions: Arc::new(MemoryActionStore::new()),
        });
        let assign = proto::Assign {
            attempt: "00000000-0000-4000-8000-000000000891".to_owned(),
            ..Default::default()
        };
        for (reason, code) in [
            (proto::KillReason::Cancelled, rpc_proto::Code::Cancelled),
            (
                proto::KillReason::DeadlineExceeded,
                rpc_proto::Code::DeadlineExceeded,
            ),
        ] {
            let (trigger, waiter) = kill_channel();
            assert!(trigger.kill(reason));
            let reservation = prepared
                .runtime
                .disk_reservations
                .try_admit(0)
                .map_err(|_| "scratch admission failed")?;
            let tiered = prepared
                .runtime
                .tiered
                .track_reads()
                .for_attempt(reservation.quota());
            let status =
                stage_assigned_attempt(&prepared.runtime, &assign, &waiter, &reservation, &tiered)
                    .await
                    .0
                    .expect_err("already killed attempt started staging");
            assert_eq!(status.code, code as i32);
            assert!(!spec.work_directory.join(&assign.attempt).exists());
        }
        prepared.runtime.graveyard.drain().await;
        Ok(())
    }

    async fn open_gated_tree_worker(
        spec: &WorkerRuntimeSpec,
        entered: Arc<Notify>,
        release: oneshot::Receiver<()>,
    ) -> TestResult<Worker<SystemClock>> {
        let mut worker = Worker::open(spec.clone(), SystemClock::new(), None).await?;
        let config = *worker.tree_cache.as_ref().ok_or("tree cache")?.config();
        let graveyard = worker.graveyard.clone();
        let release = Mutex::new(Some(release));
        worker.tree_cache = Some(
            TreeCache::open_with_evict_hook(
                spec.trees_directory.as_ref().ok_or("trees directory")?,
                Some(graveyard.dir().to_path_buf()),
                worker.disk_cas.clone(),
                config,
                move |evicted| {
                    let gate = release.lock().take();
                    if let Some(gate) = gate {
                        entered.notify_one();
                        tokio::task::block_in_place(|| {
                            let _ = gate.blocking_recv();
                        });
                    }
                    graveyard.retire_evicted_tree(evicted);
                },
            )
            .await?,
        );
        Ok(worker)
    }

    fn single_file_directory(
        name: &str,
        digest: Digest,
    ) -> TestResult<(Digest, HashMap<Digest, reapi::Directory>)> {
        let directory = reapi::Directory {
            files: vec![reapi::FileNode {
                name: name.to_owned(),
                digest: Some(to_proto(&digest)?),
                ..Default::default()
            }],
            ..Default::default()
        };
        let root = Digest::from_bytes(&directory.encode_to_vec());
        Ok((root, HashMap::from([(root, directory)])))
    }

    #[derive(Debug)]
    struct GatedTreeStore {
        contents: MemoryContentStore,
        reads: Mutex<HashMap<Digest, usize>>,
        entered: Arc<Notify>,
        release: Mutex<Option<oneshot::Receiver<()>>>,
    }

    impl ContentStore for GatedTreeStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.contents.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            use futures::StreamExt as _;

            *self.reads.lock().entry(digest).or_default() += 1;
            let Some(body) = self.contents.read(digest, range).await? else {
                return Ok(None);
            };
            let gate = self.release.lock().take();
            let Some(gate) = gate else {
                return Ok(Some(body));
            };
            let entered = Arc::clone(&self.entered);
            let wait = stream::once(async move {
                entered.notify_one();
                let _ = gate.await;
            })
            .filter_map(|()| async { None });
            Ok(Some(BlobStream {
                size: body.size,
                chunks: Box::pin(wait.chain(body.chunks)),
            }))
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            self.contents.write(digest, body).await
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_tree_leader_does_not_charge_follower_to_closed_attempt() -> TestResult {
        cancelled_cold_tree(CancelPhase::WhileStreaming).await
    }

    #[test]
    fn tree_waiter_cancel_before_reserving_does_not_fail_follower() -> TestResult {
        tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()?
            .block_on(cancelled_cold_tree(CancelPhase::BeforeReserve))
    }

    enum CancelPhase {
        BeforeReserve,
        WhileStreaming,
    }

    struct GatedTree {
        content: Arc<GatedTreeStore>,
        release: oneshot::Sender<()>,
        root: Digest,
        directories: HashMap<Digest, reapi::Directory>,
        digests: Vec<Digest>,
    }

    async fn gated_tree() -> TestResult<GatedTree> {
        let (release, gate) = oneshot::channel();
        let content = Arc::new(GatedTreeStore {
            contents: MemoryContentStore::new(),
            reads: Mutex::new(HashMap::new()),
            entered: Arc::new(Notify::new()),
            release: Mutex::new(Some(gate)),
        });
        let mut files = Vec::new();
        let mut digests = Vec::new();
        for (name, bytes) in [
            ("a", &b"first cold file"[..]),
            ("b", &b"second cold file"[..]),
        ] {
            let data = Bytes::copy_from_slice(bytes);
            let digest = Digest::from_bytes(&data);
            content.write(digest, BlobStream::from_bytes(data)).await?;
            files.push(reapi::FileNode {
                name: name.to_owned(),
                digest: Some(to_proto(&digest)?),
                ..Default::default()
            });
            digests.push(digest);
        }
        let directory = reapi::Directory {
            files,
            ..Default::default()
        };
        let root = Digest::from_bytes(&directory.encode_to_vec());
        Ok(GatedTree {
            content,
            release,
            root,
            directories: HashMap::from([(root, directory)]),
            digests,
        })
    }

    async fn cancelled_cold_tree(phase: CancelPhase) -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let tmp = TempDir::new()?;
            let mut spec = test_spec(&tmp.path().canonicalize()?, WorkerLifetime::LongLived, true)?;
            spec.worker.tree_cache_min_files = NonZeroUsize::MIN;
            let GatedTree { content, release, root, directories, digests } = gated_tree().await?;
            let stores = WorkerStores::Direct {
                content: Arc::clone(&content),
                actions: Arc::new(MemoryActionStore::new()),
            };
            let worker = Worker::open(spec.clone(), SystemClock::new(), None).await?;
            let prepared = worker.prepare_generation(stores);
            let trees = prepared.runtime.tree_cache.as_ref().ok_or("tree cache")?;
            let a = prepared.runtime.disk_reservations.try_admit(0).map_err(|_| "first admission")?;
            let b = prepared.runtime.disk_reservations.try_admit(0).map_err(|_| "second admission")?;
            let tiered_a = prepared.runtime.tiered.track_reads().for_attempt(a.quota());
            let tiered_b = prepared.runtime.tiered.track_reads().for_attempt(b.quota());
            let blocked_probe = if matches!(phase, CancelPhase::BeforeReserve) {
                let (unblock, blocking_gate) = oneshot::channel();
                let (started, blocking_started) = oneshot::channel();
                let sleeper = tokio::task::spawn_blocking(move || {
                    let _ = started.send(());
                    let _ = blocking_gate.blocking_recv();
                });
                blocking_started.await?;
                Some((unblock, sleeper))
            } else {
                None
            };
            let mut first = Box::pin(trees.get_or_materialize_from(
                root, &directories, &tiered_a, DownloadWindow::new(NonZeroUsize::MIN),
            ));
            if blocked_probe.is_some() {
                assert!(futures::poll!(first.as_mut()).is_pending());
                assert!(content.reads.lock().is_empty());
                assert_eq!(prepared.runtime.disk_reservations.store_usage().promised, 0);
            } else {
                tokio::select! {
                    () = content.entered.notified() => {},
                    result = &mut first => return Err(format!("first tree finished before gate: {result:?}").into()),
                }
                assert_eq!(prepared.runtime.disk_reservations.store_usage().promised, digests[0].size());
                assert_eq!(a.usage().promised, 0);
            }
            let mut second = Box::pin(trees.get_or_materialize_from(
                root, &directories, &tiered_b, DownloadWindow::new(NonZeroUsize::MIN),
            ));
            assert!(futures::poll!(second.as_mut()).is_pending());
            drop(first);
            drop(a);
            if let Some((unblock, sleeper)) = blocked_probe {
                unblock.send(()).map_err(|()| "blocking probe gate closed")?;
                sleeper.await?;
                tokio::select! {
                    () = content.entered.notified() => {},
                    result = &mut second => return Err(format!("second tree finished before gate: {result:?}").into()),
                }
                assert_eq!(prepared.runtime.disk_reservations.store_usage().promised, digests[0].size());
            }
            release.send(()).map_err(|()| "gate closed")?;
            let lease = second.await?.ok_or("tree was not materialized")?;
            assert_eq!(fs::read(lease.path().join("a"))?, b"first cold file");
            assert_eq!(fs::read(lease.path().join("b"))?, b"second cold file");
            for digest in &digests {
                assert_eq!(
                    content.reads.lock().get(digest),
                    Some(&1),
                    "expected one GET per blob"
                );
            }
            tiered_a.drain_attempt().await;
            tiered_b.drain_attempt().await;
            assert_eq!(b.usage().promised, 0);
            assert_eq!(b.usage().owned, 0);
            let ledger = prepared.runtime.disk_reservations.clone();
            let store_usage = ledger.store_usage();
            assert_eq!(store_usage.promised, 0);
            assert_eq!(store_usage.owned, digests.iter().map(Digest::size).sum::<u64>());
            drop(lease);
            trees.shutdown().await;
            drop(prepared);
            worker.close().await;
            assert_eq!(tiered_b.disk().tree_pinned_bytes(), 0);
            assert_eq!(ledger.store_usage().owned, 0);
            Ok(())
        })
        .await?
    }

    #[derive(Debug)]
    struct StalledContentStore {
        contents: MemoryContentStore,
        digest: Digest,
        stalled: Arc<Notify>,
    }

    impl ContentStore for StalledContentStore {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.contents.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            use futures::StreamExt as _;

            let Some(body) = self.contents.read(digest, range).await? else {
                return Ok(None);
            };
            if digest != self.digest {
                return Ok(Some(body));
            }
            let stalled = Arc::clone(&self.stalled);
            let chunks = body.chunks.chain(stream::poll_fn(move |_| {
                stalled.notify_one();
                std::task::Poll::Pending
            }));
            Ok(Some(BlobStream {
                size: body.size,
                chunks: Box::pin(chunks),
            }))
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            self.contents.write(digest, body).await
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cache_shutdown_cancels_stalled_stream_and_joins_filesystem_work() -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let tmp = TempDir::new()?;
            let mut spec = test_spec(&tmp.path().canonicalize()?, WorkerLifetime::LongLived, true)?;
            spec.worker.tree_cache_min_files = NonZeroUsize::MIN;
            spec.worker.tree_cache_max_trees = NonZeroUsize::MIN;
            let payload = Bytes::from_static(b"never-finishing-worker-stream");
            let digest = Digest::from_bytes(&payload);
            let stalled = Arc::new(Notify::new());
            let content = Arc::new(StalledContentStore {
                contents: MemoryContentStore::new(),
                digest,
                stalled: Arc::clone(&stalled),
            });
            content
                .write(digest, BlobStream::from_bytes(payload))
                .await?;
            let stores = WorkerStores::Direct {
                content,
                actions: Arc::new(MemoryActionStore::new()),
            };
            let entered = Arc::new(Notify::new());
            let (release, gate) = oneshot::channel();
            let worker = open_gated_tree_worker(&spec, Arc::clone(&entered), gate).await?;
            let prepared = worker.prepare_generation(stores);
            let disk = prepared.runtime.tiered.disk();
            let resident = Bytes::from_static(b"resident-worker-tree");
            let resident_digest = Digest::from_bytes(&resident);
            disk.write(resident_digest, BlobStream::from_bytes(resident))
                .await?;
            let trees = prepared.runtime.tree_cache.as_ref().ok_or("tree cache")?;
            let (old_root, old_dirs) = single_file_directory("old", resident_digest)?;
            drop(
                trees
                    .get_or_materialize(old_root, &old_dirs)
                    .await?
                    .ok_or("old tree")?,
            );

            // Hold an eviction's tracked filesystem task before graveyard dispatch.
            let (new_root, new_dirs) = single_file_directory("new", resident_digest)?;
            let mut building = Box::pin(trees.get_or_materialize(new_root, &new_dirs));
            assert!(futures::poll!(building.as_mut()).is_pending());
            entered.notified().await;
            drop(building);

            // A second tree owns a CAS fetch whose stream never reaches EOF.
            let (stalled_root, stalled_dirs) = single_file_directory("stalled", digest)?;
            let reservation = prepared.runtime.disk_reservations.try_admit(0).map_err(|_| "scratch reservation")?;
            let tiered = prepared.runtime.tiered.for_attempt(reservation.quota());
            let mut staging = Box::pin(trees.get_or_materialize_from(
                stalled_root,
                &stalled_dirs,
                &tiered,
                DownloadWindow::new(NonZeroUsize::MIN),
            ));
            tokio::select! {
                () = stalled.notified() => {},
                result = &mut staging => return Err(format!("staged before stream stalled: {result:?}").into()),
            }
            drop(staging);

            let mut shutdown = Box::pin(drain_generation_caches(&prepared.runtime));
            let pending = futures::poll!(shutdown.as_mut()).is_pending();
            let released = release.send(());
            assert!(
                pending,
                "worker released ownership of unfinished filesystem work"
            );
            released.map_err(|()| "eviction gate closed")?;
            shutdown.await;

            assert!(disk.read(digest, ByteRange::FULL).await?.is_none());
            assert!(disk.pin_attempt(digest, false).is_none());
            assert!(!trees.contains(stalled_root));
            assert_eq!(
                fs::read_dir(disk.root().join(gang_cas::TMP_DIR_NAME))?.count(),
                0
            );
            assert_eq!(fs::read_dir(trees.root().join(".tmp"))?.count(), 0);
            assert_eq!(prepared.runtime.graveyard.in_flight(), 0);
            assert_eq!(prepared.runtime.graveyard.failures(), 0);
            assert_eq!(fs::read_dir(prepared.runtime.graveyard.dir())?.count(), 0);
            drop(prepared);
            worker.close().await;
            Ok(())
        })
        .await?
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn renewal_drains_cancelled_tree_build_and_reuses_warm_worker_across_generations()
    -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let tmp = TempDir::new()?;
            let mut spec = test_spec(&tmp.path().canonicalize()?, WorkerLifetime::LongLived, true)?;
            spec.worker.tree_cache_min_files = NonZeroUsize::MIN;
            spec.worker.tree_cache_max_trees = NonZeroUsize::MIN;
            let stores = WorkerStores::Direct {
                content: Arc::new(MemoryContentStore::new()),
                actions: Arc::new(MemoryActionStore::new()),
            };
            let entered = Arc::new(Notify::new());
            let (release_tx, release_rx) = oneshot::channel();
            let worker = open_gated_tree_worker(&spec, Arc::clone(&entered), release_rx).await?;

            // A second Worker::open on the live cache directory is refused immediately with a Fix.
            let second_err = Worker::open(spec.clone(), SystemClock::new(), None)
                .await
                .err()
                .ok_or("live worker cache directory was opened twice")?;
            assert!(matches!(
                second_err,
                WorkerError::Cache(PortError::Rejected {
                    reason: Rejection::CacheDirectoryLocked,
                    ..
                })
            ));
            assert!(gang_types::Fix::fix(&second_err).is_some());

            // Generation 1: populate DiskCas, warm old_root, start a cancelled new_root build.
            let gen1 = worker.prepare_generation(stores.clone());
            let payload = Bytes::from_static(b"renewal-tree-payload");
            let digest = Digest::from_bytes(&payload);
            gen1.runtime
                .tiered
                .disk()
                .write(digest, BlobStream::from_bytes(payload.clone()))
                .await?;
            let trees = gen1.runtime.tree_cache.as_ref().ok_or("tree cache")?;
            let (old_root, old_dirs) = single_file_directory("old", digest)?;
            drop(
                trees
                    .get_or_materialize(old_root, &old_dirs)
                    .await?
                    .ok_or("old tree")?,
            );
            let (new_root, new_dirs) = single_file_directory("new", digest)?;
            let mut staging = Box::pin(trees.get_or_materialize(new_root, &new_dirs));
            assert!(futures::poll!(staging.as_mut()).is_pending());
            entered.notified().await;
            drop(staging);

            // Eviction has detached the old tree, but its cleanup is not queued until release.
            assert_eq!(gen1.runtime.graveyard.in_flight(), 0);
            assert_eq!(fs::read_dir(gen1.runtime.graveyard.dir())?.count(), 1);
            let mut drain = Box::pin(drain_generation_caches(&gen1.runtime));
            assert!(
                futures::poll!(drain.as_mut()).is_pending(),
                "generation ended while its cancelled staging still owned a tree build"
            );
            release_tx.send(()).map_err(|()| "tree gate closed")?;
            drain.await;
            assert!(
                !trees.contains(new_root),
                "cancelled tree build published after generation drain"
            );
            assert_eq!(gen1.runtime.graveyard.failures(), 0);
            assert_eq!(gen1.runtime.graveyard.in_flight(), 0);
            assert_eq!(fs::read_dir(gen1.runtime.graveyard.dir())?.count(), 0);
            drop(gen1);

            // Drop a sentinel in `<work>` to prove generation 2 does not re-sweep `<work>`.
            let sentinel = spec.work_directory.join("keep-across-generation");
            fs::write(&sentinel, b"still-here")?;

            // Generation 2 reuses the same process-lifetime Worker without re-locking or re-sweeping.
            let gen2 = worker.prepare_generation(stores);
            assert!(
                sentinel.exists(),
                "generation reuse must not re-sweep <work>; startup sweep is for crash leftovers only"
            );
            let warm_trees = gen2.runtime.tree_cache.as_ref().ok_or("warm tree cache")?;
            assert_eq!(fs::read_dir(gen2.runtime.graveyard.dir())?.count(), 0);
            assert_eq!(gen2.runtime.graveyard.failures(), 0);
            let blob = gen2
                .runtime
                .tiered
                .disk()
                .read(digest, ByteRange::FULL)
                .await?
                .ok_or("warm blob")?;
            assert_eq!(blob.collect().await?, payload);
            let tree = warm_trees
                .get_or_materialize(new_root, &new_dirs)
                .await?
                .ok_or("warm tree")?;
            assert_eq!(fs::read(tree.path().join("new"))?, payload.as_ref());
            drop(tree);
            drain_generation_caches(&gen2.runtime).await;
            drop(gen2);
            worker.close().await;
            gang_os::fs::remove_dir_optional(tmp.path())?;
            Ok(())
        })
        .await?
    }

    #[test]
    fn closing_worker_drains_cancelled_tree_build_and_its_graveyard_work() -> TestResult {
        run_locking(async {
            tokio::time::timeout(Duration::from_secs(10), async {
            let tmp = TempDir::new()?;
            let mut spec = test_spec(&tmp.path().canonicalize()?, WorkerLifetime::LongLived, true)?;
            spec.worker.tree_cache_min_files = NonZeroUsize::MIN;
            spec.worker.tree_cache_max_trees = NonZeroUsize::MIN;
            let entered = Arc::new(Notify::new());
            let (release_tx, release_rx) = oneshot::channel();
            let worker = open_gated_tree_worker(&spec, Arc::clone(&entered), release_rx).await?;
            let graveyard_dir = worker.graveyard.dir().to_path_buf();
            let payload = Bytes::from_static(b"close-tree-payload");
            let digest = Digest::from_bytes(&payload);
            worker
                .disk_cas
                .write(digest, BlobStream::from_bytes(payload))
                .await?;
            let trees = worker.tree_cache.clone().ok_or("tree cache")?;
            let (old_root, old_dirs) = single_file_directory("old", digest)?;
            drop(
                trees
                    .get_or_materialize(old_root, &old_dirs)
                    .await?
                    .ok_or("old tree")?,
            );
            let (new_root, new_dirs) = single_file_directory("new", digest)?;
            let mut staging = Box::pin(trees.get_or_materialize(new_root, &new_dirs));
            assert!(futures::poll!(staging.as_mut()).is_pending());
            entered.notified().await;
            drop(staging);

            assert_eq!(fs::read_dir(&graveyard_dir)?.count(), 1);
            let mut closing = Box::pin(worker.close());
            assert!(
                futures::poll!(closing.as_mut()).is_pending(),
                "close returned while cancelled tree build and graveyard work were still in flight"
            );
            release_tx.send(()).map_err(|()| "tree gate closed")?;
            closing.await;
            assert!(!trees.contains(new_root));
            assert_eq!(fs::read_dir(&graveyard_dir)?.count(), 0);
            drop(trees);

            // Closing released the cache directory lock, so a new Worker can open immediately.
            let reopened = Worker::open(spec, SystemClock::new(), None).await?;
            reopened.close().await;
            gang_os::fs::remove_dir_optional(tmp.path())?;
            Ok(())
        })
        .await?
        })
    }

    #[test]
    fn corrupt_generation_consumes_worker_and_releases_cache_lock() -> TestResult {
        run_locking(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                let tmp = TempDir::new()?;
                let root = tmp.path().canonicalize()?;
                let mut spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
                let action_pool = cordoning_action_pool(&root)?;
                spec.memory_pool = Some(action_pool.clone());
                let worker = Worker::open(spec.clone(), SystemClock::new(), None).await?;

                // Poison the graveyard's cgroup cleanup state so the generation exits with corruption.
                let busy_scope = action_pool.cgroup.join("stuck-scope");
                fs::create_dir(&busy_scope)?;
                fs::write(busy_scope.join("cgroup.kill"), "1")?;
                fs::write(busy_scope.join("occupant"), "still-present")?;
                {
                    let retirement = worker
                        .graveyard
                        .begin_cgroup_retirement(&action_pool, busy_scope.clone());
                    let _ = retirement.finish(&SystemClock::new()).await;
                }
                worker.graveyard.drain().await;
                assert!(worker.graveyard.cgroup_cordon_required());

                let stores = WorkerStores::Direct {
                    content: Arc::new(MemoryContentStore::new()),
                    actions: Arc::new(MemoryActionStore::new()),
                };
                let error = worker
                    .run(stores, std::future::pending, std::future::pending())
                    .await
                    .err()
                    .ok_or("corrupt generation returned a reusable Worker")?;
                assert!(matches!(error, WorkerError::CgroupCleanupExhausted));

                // Because `run` consumed, closed, and dropped the failed Worker, a fresh Worker can
                // open the cache directory immediately (and the old Worker cannot reach another run).
                let fresh = Worker::open(spec, SystemClock::new(), None).await?;
                fresh.close().await;
                gang_os::fs::remove_dir_optional(tmp.path())?;
                Ok(())
            })
            .await?
        })
    }

    async fn run_one_action_generation(
        worker: Worker<SystemClock>,
        stores: WorkerStores<MemoryContentStore, MemoryActionStore>,
        addr: std::net::SocketAddr,
        sessions: &mut mpsc::Receiver<MockSession>,
        worker_id: &str,
        attempt: &str,
        action: (Digest, Bytes, Bytes),
    ) -> TestResult<Worker<SystemClock>> {
        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            worker
                .run(stores, endpoint_connector(addr), async move {
                    let _ = stop_rx.await;
                })
                .await
        });
        let (mut session, _) = expect_register_and_ack(sessions, worker_id).await?;
        session
            .outbound_tx
            .send(Ok(assign_frame(
                attempt,
                action.0,
                Some(action.1),
                Some(action.2),
                256,
            )?))
            .await?;
        assert!(matches!(
            next_non_keepalive(&mut session.inbound_rx).await?,
            WorkerKind::Accept(_)
        ));
        assert!(matches!(
            next_non_keepalive(&mut session.inbound_rx).await?,
            WorkerKind::Executed(_)
        ));
        assert!(matches!(
            next_non_keepalive(&mut session.inbound_rx).await?,
            WorkerKind::Completed(_)
        ));
        let _ = stop_tx.send(());
        Ok(handle.await??)
    }

    #[test]
    fn two_generations_on_one_worker_keep_cas_warm_without_resweeping() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
            let content = Arc::new(MemoryContentStore::new());
            let actions = Arc::new(MemoryActionStore::new());
            let input_payload = Bytes::from_static(b"warm-across-generations");
            let input_digest = Digest::from_bytes(&input_payload);
            let action = seed_action_in_store(
                &content,
                WRITE_OUTPUT_CHILD,
                Vec::new(),
                vec!["result.txt".to_owned()],
                vec![("in.txt".to_owned(), input_payload)],
            )
            .await?;

            let (controller, mut sessions) = MockController::new();
            let (addr, server) = spawn_mock_server(controller, None).await?;

            // Generation 1 pulls `input_digest` into `DiskCas` and `input_root_digest` into
            // `DirectoryCache`.
            let decoded_action = reapi::Action::decode(action.1.as_ref())?;
            let input_root_digest = from_proto(
                decoded_action
                    .input_root_digest
                    .as_ref()
                    .ok_or("action input root digest")?,
            )?;
            let worker = Worker::open(spec.clone(), SystemClock::new(), None).await?;
            let worker = run_one_action_generation(
                worker,
                WorkerStores::Direct { content, actions },
                addr,
                &mut sessions,
                "inst-e5-00000000-0000-4000-8000-000000000501",
                "00000000-0000-4000-8000-000000000601",
                action.clone(),
            )
            .await?;

            // Leave a sentinel in `<work>` and verify both `DiskCas` and `DirectoryCache` stay warm.
            let sentinel = spec.work_directory.join("keep-across-gen-run");
            fs::write(&sentinel, b"ok")?;
            assert!(worker.disk_cas.pin_attempt(input_digest, false).is_some());
            assert!(
                worker.dir_cache.get(&input_root_digest).is_some(),
                "DirectoryCache must remain warm after generation 1"
            );

            // Generation 2 reuses the same `Worker` with an empty slow store: it succeeds only
            // because `DiskCas` and `DirectoryCache` stayed warm without re-locking or re-sweeping.
            let worker = run_one_action_generation(
                worker,
                WorkerStores::Direct {
                    content: Arc::new(MemoryContentStore::new()),
                    actions: Arc::new(MemoryActionStore::new()),
                },
                addr,
                &mut sessions,
                "inst-e5-00000000-0000-4000-8000-000000000502",
                "00000000-0000-4000-8000-000000000602",
                action,
            )
            .await?;
            assert!(sentinel.exists(), "generation 2 must not re-sweep <work>");
            assert!(
                worker.dir_cache.get(&input_root_digest).is_some(),
                "DirectoryCache must remain warm after generation 2"
            );
            worker.close().await;
            server.abort();
            Ok(())
        })
    }

    #[test]
    fn refused_second_open_preserves_live_work_graveyard_and_trees() -> TestResult {
        run_locking(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                let tmp = TempDir::new()?;
                let root = tmp.path().canonicalize()?;
                let spec = test_spec(&root, WorkerLifetime::LongLived, true)?;
                let prelocked = gang_os::DirectoryLock::try_exclusive(&spec.fast_cas_directory)?
                    .ok_or("first lock should succeed")?;
                let worker =
                    Worker::open(spec.clone(), SystemClock::new(), Some(prelocked)).await?;

                // Plant sentinels in every mutable directory that `Worker::open` sweeps or resets.
                let work_sentinel = spec.work_directory.join("live-attempt");
                fs::write(&work_sentinel, b"active-work")?;
                let graveyard_sentinel = worker.graveyard.dir().join("live-graveyard-entry");
                fs::write(&graveyard_sentinel, b"active-graveyard")?;
                let trees_dir = spec.trees_directory.as_ref().ok_or("trees directory")?;
                let trees_sentinel = trees_dir.join("live-tree-entry");
                fs::write(&trees_sentinel, b"active-tree")?;

                // A second `Worker::open` must fail on the cache lock before touching any directory.
                let err = Worker::open(spec.clone(), SystemClock::new(), None)
                    .await
                    .err()
                    .ok_or("second Worker::open must be refused while first holds the lock")?;
                assert!(matches!(
                    err,
                    WorkerError::Cache(PortError::Rejected {
                        reason: Rejection::CacheDirectoryLocked,
                        ..
                    })
                ));
                assert!(gang_types::Fix::fix(&err).is_some());
                assert_eq!(fs::read(&work_sentinel)?, b"active-work");
                assert_eq!(fs::read(&graveyard_sentinel)?, b"active-graveyard");
                assert_eq!(fs::read(&trees_sentinel)?, b"active-tree");

                worker.close().await;

                // Once the live worker closes, a fresh `Worker::open` succeeds immediately.
                let reopened = Worker::open(spec, SystemClock::new(), None).await?;
                reopened.close().await;
                gang_os::fs::remove_dir_optional(tmp.path())?;
                Ok(())
            })
            .await?
        })
    }

    #[test]
    fn open_accepts_equivalent_lock_path_and_rejects_mismatched_or_replaced_lock() -> TestResult {
        run_locking(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                let tmp = TempDir::new()?;
                let root = tmp.path().canonicalize()?;
                let spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
                fs::create_dir_all(&spec.fast_cas_directory)?;

                // An equivalent path (symlink) to the same directory inode is accepted.
                let cas_alias = root.join("fast-cas-alias");
                std::os::unix::fs::symlink(&spec.fast_cas_directory, &cas_alias)?;
                let alias_lock = gang_os::DirectoryLock::try_exclusive(&cas_alias)?
                    .ok_or("alias lock should succeed")?;
                let worker =
                    Worker::open(spec.clone(), SystemClock::new(), Some(alias_lock)).await?;
                worker.close().await;

                // A lock held on a different directory is rejected as invalid configuration.
                let other_cas = root.join("other-fast-cas");
                let other_lock = gang_os::DirectoryLock::try_exclusive(&other_cas)?
                    .ok_or("other lock should succeed")?;
                let mismatch = Worker::open(spec.clone(), SystemClock::new(), Some(other_lock))
                    .await
                    .err()
                    .ok_or("lock on a different directory must be rejected")?;
                assert!(matches!(mismatch, WorkerError::Config(_)));

                // A lock whose directory was replaced after locking is also rejected.
                let stale_lock = gang_os::DirectoryLock::try_exclusive(&spec.fast_cas_directory)?
                    .ok_or("initial lock should succeed")?;
                let moved_cas = root.join("fast-cas-moved");
                fs::rename(&spec.fast_cas_directory, &moved_cas)?;
                fs::create_dir_all(&spec.fast_cas_directory)?;
                let replaced = Worker::open(spec, SystemClock::new(), Some(stale_lock))
                    .await
                    .err()
                    .ok_or("replaced directory inode must be rejected")?;
                assert!(matches!(replaced, WorkerError::Config(_)));

                gang_os::fs::remove_dir_optional(tmp.path())?;
                Ok(())
            })
            .await?
        })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn renewal_keeps_cached_tree_warm_across_generations() -> TestResult {
        tokio::time::timeout(Duration::from_secs(10), async {
            let tmp = TempDir::new()?;
            let mut spec = test_spec(&tmp.path().canonicalize()?, WorkerLifetime::LongLived, true)?;
            spec.worker.tree_cache_min_files = NonZeroUsize::MIN;
            spec.worker.tree_cache_max_trees = NonZeroUsize::new(2).ok_or("max trees")?;
            let stores = WorkerStores::Direct {
                content: Arc::new(MemoryContentStore::new()),
                actions: Arc::new(MemoryActionStore::new()),
            };
            let worker = Worker::open(spec.clone(), SystemClock::new(), None).await?;

            // Generation 1 materializes a cached tree and drains cleanly.
            let gen1 = worker.prepare_generation(stores.clone());
            let payload = Bytes::from_static(b"warm-tree-across-renewal");
            let digest = Digest::from_bytes(&payload);
            gen1.runtime
                .tiered
                .disk()
                .write(digest, BlobStream::from_bytes(payload.clone()))
                .await?;
            let trees = gen1.runtime.tree_cache.as_ref().ok_or("tree cache")?;
            let (kept_root, kept_dirs) = single_file_directory("kept", digest)?;
            let gen1_lease = trees
                .get_or_materialize(kept_root, &kept_dirs)
                .await?
                .ok_or("gen1 tree lease")?;
            let gen1_tree_path = gen1_lease.path().to_path_buf();
            drop(gen1_lease);
            assert!(trees.contains(kept_root));
            drain_generation_caches(&gen1.runtime).await;
            drop(gen1);

            // Generation 2 reuses the same process-lifetime `TreeCache`: `kept_root` is already
            // present and hits without re-materializing even when passed an empty directory map.
            let gen2 = worker.prepare_generation(stores);
            let warm_trees = gen2.runtime.tree_cache.as_ref().ok_or("warm tree cache")?;
            assert!(
                warm_trees.contains(kept_root),
                "TreeCache must retain materialized trees across generations"
            );
            let empty_dirs = HashMap::new();
            let gen2_lease = warm_trees
                .get_or_materialize(kept_root, &empty_dirs)
                .await?
                .ok_or("gen2 warm tree hit")?;
            assert_eq!(gen2_lease.path(), gen1_tree_path);
            assert_eq!(fs::read(gen2_lease.path().join("kept"))?, payload.as_ref());
            drop(gen2_lease);
            drain_generation_caches(&gen2.runtime).await;
            drop(gen2);

            worker.close().await;
            gang_os::fs::remove_dir_optional(tmp.path())?;
            Ok(())
        })
        .await?
    }

    #[test]
    fn deadline_kill_cancels_upload_without_publishing_and_retires_attempt() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let mut upload = start_blocked_upload(&tmp.path().canonicalize()?).await?;
            upload
                .session
                .outbound_tx
                .send(Ok(proto::ControllerMessage {
                    kind: Some(ControllerKind::Kill(proto::Kill {
                        attempt: upload.attempt.to_owned(),
                        reason: proto::KillReason::DeadlineExceeded as i32,
                    })),
                }))
                .await?;
            let WorkerKind::Completed(completed) = tokio::time::timeout(
                Duration::from_secs(5),
                next_non_keepalive(&mut upload.session.inbound_rx),
            )
            .await??
            else {
                return Err("expected Completed after upload cancellation".into());
            };
            assert_eq!(completed.attempt, upload.attempt);
            let Some(proto::completed::Outcome::Status(status)) = completed.outcome else {
                return Err("cancelled upload published an ActionResult".into());
            };
            assert_eq!(status.code, rpc_proto::Code::DeadlineExceeded as i32);
            tokio::time::timeout(Duration::from_secs(5), upload.content.cancelled.notified())
                .await?;
            assert!(!upload.spec.work_directory.join(upload.attempt).exists());
            assert_eq!(upload.actions.put_calls(), 0);
            let _ = upload.stop.send(());
            tokio::time::timeout(Duration::from_secs(5), upload.worker).await???;
            upload.server.abort();
            Ok(())
        })
    }

    #[test]
    fn disconnect_cancels_upload_before_replacement_session_acknowledges() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let mut upload = start_blocked_upload(&tmp.path().canonicalize()?).await?;
            drop(upload.session);
            let (replacement, _) = tokio::time::timeout(
                Duration::from_secs(5),
                expect_register_and_ack(
                    &mut upload.sessions,
                    "inst-e5-00000000-0000-4000-8000-000000000025",
                ),
            )
            .await??;
            tokio::time::timeout(Duration::from_secs(5), upload.content.cancelled.notified())
                .await?;
            assert!(!upload.spec.work_directory.join(upload.attempt).exists());
            assert_eq!(upload.actions.put_calls(), 0);
            let _ = upload.stop.send(());
            tokio::time::timeout(Duration::from_secs(5), upload.worker).await???;
            drop(replacement);
            upload.server.abort();
            Ok(())
        })
    }

    #[test]
    fn direct_end_to_end_assign_accept_executed_before_completed_and_graveyard() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            fs::create_dir_all(root.join("work/.graveyard/old"))?;
            fs::write(root.join("work/stale-file"), b"old")?;

            // The reported peak is the sampled working set whenever the sampler measured the
            // attempt, and the sandbox's own report only when it did not (`AttemptUsage`). The
            // report is what this test feeds the action result, so the memory sampling interval
            // is out of reach and cannot measure the child, however long it lives.
            let mut spec = test_spec(&root, WorkerLifetime::LongLived, true)?;
            spec.actions = Arc::new(ActionsConfig {
                memory: gang_config::MemoryTuning {
                    sample_interval: gang_types::NonZeroDuration::from_hours(1),
                    ..Default::default()
                },
                ..Default::default()
            });
            let content = Arc::new(MemoryContentStore::new());
            let actions = Arc::new(MemoryActionStore::new());
            let (controller, mut sessions) = MockController::new();
            let (addr, server) = spawn_mock_server(controller, None).await?;
            let (stop_tx, stop_rx) = oneshot::channel::<()>();
            let worker_handle = spawn_direct_worker(
                spec.clone(),
                Arc::clone(&content),
                Arc::clone(&actions),
                addr,
                stop_rx,
            );

            let (mut session, reg) = expect_register_and_ack(
                &mut sessions,
                "inst-e5-00000000-0000-4000-8000-000000000001",
            )
            .await?;
            assert_eq!(reg.instance, "inst-e5");
            assert!(!reg.single_use);
            assert!(!root.join("work/stale-file").exists());
            assert!(!root.join("work/.graveyard/old").exists());

            for (attempt_id, measurement, expected) in [
                (
                    "00000000-0000-4000-8000-000000000101",
                    "with-peak",
                    Some((Some(123_457), Some(0))),
                ),
                (
                    "00000000-0000-4000-8000-000000000102",
                    "without-peak",
                    Some((None, None)),
                ),
                ("00000000-0000-4000-8000-000000000103", "unmeasured", None),
            ] {
                let (action_digest, action_bytes, cmd_bytes) = seed_action_in_store(
                    &content,
                    WRITE_OUTPUT_CHILD,
                    vec![reapi::command::EnvironmentVariable {
                        name: "TEST_ACTION_USAGE".to_owned(),
                        value: measurement.to_owned(),
                    }],
                    vec!["result.txt".to_owned()],
                    vec![("input.txt".to_owned(), Bytes::from_static(b"in"))],
                )
                .await?;
                session
                    .outbound_tx
                    .send(Ok(assign_frame(
                        attempt_id,
                        action_digest,
                        Some(action_bytes),
                        Some(cmd_bytes),
                        1024,
                    )?))
                    .await?;
                let result =
                    expect_accept_executed_completed(&mut session.inbound_rx, attempt_id).await?;
                assert_action_usage(&result, measurement, expected)?;
                assert_output_and_cached(&content, &actions, action_digest, &result).await?;
                assert!(!spec.work_directory.join(attempt_id).exists());
            }

            let _ = stop_tx.send(());
            worker_handle.await??;
            assert!(
                !spec
                    .work_directory
                    .join(".graveyard")
                    .join("00000000-0000-4000-8000-000000000101")
                    .exists()
            );
            assert!(matches!(
                next_non_keepalive(&mut session.inbound_rx).await?,
                WorkerKind::GoingAway(_)
            ));
            server.abort();
            Ok(())
        })
    }

    /// A store that, when `hang` is set, never answers a read of a blob it holds.
    #[derive(Debug)]
    struct HangsOnHeldBlobs {
        inner: Arc<MemoryContentStore>,
        hang: bool,
    }

    impl ContentStore for HangsOnHeldBlobs {
        async fn find_missing(
            &self,
            digests: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            self.inner.find_missing(digests, missing).await
        }

        async fn read(
            &self,
            digest: Digest,
            range: ByteRange,
        ) -> Result<Option<BlobStream>, PortError> {
            if self.hang && self.inner.contains(digest) {
                std::future::pending::<()>().await;
            }
            self.inner.read(digest, range).await
        }

        async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
            self.inner.write(digest, body).await
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    /// What the controller says in `Registered` decides whether the worker asks it for blobs: the
    /// two inputs' directories are read through the controller exactly when it advertised a limit.
    #[test]
    fn the_limit_a_controller_registers_with_decides_where_a_direct_worker_reads() -> TestResult {
        run_gated(async {
            for (advertised, relayed) in [(0_u64, 0_u64), (1024 * 1024, 2)] {
                let tmp = TempDir::new()?;
                let root = tmp.path().canonicalize()?;
                let mut spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
                spec.worker.tree_cache_min_files = NonZeroUsize::MIN;
                let content = Arc::new(MemoryContentStore::new());
                let actions = Arc::new(MemoryActionStore::new());
                let (_, action_bytes, command) = seed_action_in_store(
                    &content,
                    WRITE_OUTPUT_CHILD,
                    Vec::new(),
                    Vec::new(),
                    vec![("input".to_owned(), Bytes::from_static(b"missing-input"))],
                )
                .await?;
                let mut action = reapi::Action::decode(action_bytes)?;
                let directory = from_proto(action.input_root_digest.as_ref().ok_or("root")?)?;
                let parent = reapi::Directory {
                    directories: vec![reapi::DirectoryNode {
                        name: "sub".to_owned(),
                        digest: Some(to_proto(&directory)?),
                    }],
                    ..Default::default()
                };
                let parent_digest = content.insert(Bytes::from(parent.encode_to_vec()));
                action.input_root_digest = Some(to_proto(&parent_digest)?);
                // The input file is absent, so staging ends after reading the two directories.
                let _ = content.remove(Digest::from_bytes(b"missing-input"));
                let action_digest = Digest::from_bytes(&action.encode_to_vec());
                let (controller, mut sessions) = MockController::new();
                let (addr, server) = spawn_mock_server(
                    controller,
                    Some((Arc::clone(&content), Arc::clone(&actions))),
                )
                .await?;
                let (stop_tx, stop_rx) = oneshot::channel();
                // With a limit advertised, the store never answers for a blob it holds: only the
                // controller can, so the read cannot be won by timing.
                let store = Arc::new(HangsOnHeldBlobs {
                    inner: content,
                    hang: advertised > 0,
                });
                let worker = spawn_direct_worker(spec, store, actions, addr, stop_rx);
                let (mut session, _) = expect_register_and_ack_advertising(
                    &mut sessions,
                    "inst-e5-00000000-0000-4000-8000-000000000001",
                    advertised,
                )
                .await?;
                session
                    .outbound_tx
                    .send(Ok(assign_frame(
                        "00000000-0000-4000-8000-000000000101",
                        action_digest,
                        Some(Bytes::from(action.encode_to_vec())),
                        Some(command),
                        1024,
                    )?))
                    .await?;
                assert!(matches!(
                    next_non_keepalive(&mut session.inbound_rx).await?,
                    WorkerKind::Accept(_)
                ));
                let WorkerKind::Completed(completed) =
                    next_non_keepalive(&mut session.inbound_rx).await?
                else {
                    return Err("expected failed completion".into());
                };
                let fetch = completed.input_fetch.ok_or("no input fetch telemetry")?;
                assert_eq!(
                    (fetch.relayed_blobs, fetch.remote_blobs),
                    (relayed, 2 - relayed),
                    "advertised {advertised}"
                );
                let _ = stop_tx.send(());
                worker.await??;
                server.abort();
            }
            Ok(())
        })
    }

    /// `CloudWatch` sums what a counter exports: each interval must carry that interval's reads and
    /// say it is a counter, not a running total marked as a gauge. Every small read is timed, by
    /// the same `result` plus `direct`, which the counter of reads asked of the controller leaves
    /// out.
    #[test]
    fn small_reads_export_the_reads_of_each_interval_and_how_long_each_took() {
        use crate::emf::{Exported, Series};

        let exported = Exported::new();
        let observe = small_reads(&exported.meter("gang.worker.relay"));

        for (result, millis) in [
            (RelayResult::Served, 2),
            (RelayResult::Served, 4),
            (RelayResult::Served, 6),
            (RelayResult::Overtaken, 35),
            (RelayResult::Direct, 26),
        ] {
            observe(result, Duration::from_millis(millis));
        }
        let first = exported.flush();
        assert_eq!(
            first.series("gang.worker.relay.reads"),
            [
                Series::new("overtaken", "counter", 1),
                Series::new("served", "counter", 3),
            ],
            "a read that asked nobody is not a read asked of the controller"
        );
        let durations = first.histogram("gang.worker.read.duration");
        let counted: Vec<(&str, u64)> = durations
            .iter()
            .map(|(result, count, _)| (result.as_str(), *count))
            .collect();
        assert_eq!(
            counted,
            [("direct", 1), ("overtaken", 1), ("served", 3)],
            "every small read is timed"
        );
        let served = durations[2].2;
        assert!(
            (served - 0.012).abs() < 1e-9,
            "the three served reads took 12 ms together, not {served} s"
        );

        observe(RelayResult::Served, Duration::from_millis(1));
        observe(RelayResult::Failed, Duration::from_millis(30));
        assert_eq!(
            exported.series("gang.worker.relay.reads"),
            [
                Series::new("failed", "counter", 1),
                Series::new("served", "counter", 1),
            ],
            "the second interval carries its own reads, not the running total"
        );
    }

    #[test]
    fn the_tree_levels_and_wait_of_an_attempt_reach_its_report_in_microseconds() {
        let mut stats = proto::InputFetchStats::default();

        record_reads(
            &mut stats,
            ReadStats {
                tree_levels: 8,
                tree_wait: Duration::from_micros(93_500),
                dir_cache_hits: 5,
                dir_disk_hits: 3,
                dir_relayed: 2,
                dir_s3: 1,
                ..ReadStats::default()
            },
        );

        assert_eq!((stats.tree_levels, stats.tree_wait_micros), (8, 93_500));
        assert_eq!(
            (
                stats.dir_cache_hits,
                stats.dir_disk_hits,
                stats.dir_relayed,
                stats.dir_s3
            ),
            (5, 3, 2, 1)
        );
    }

    /// The limit in force follows the session: the controller that registered sets it, and between
    /// sessions nobody is asked.
    #[test]
    fn the_relay_limit_is_the_registered_controllers_and_zero_between_sessions() -> TestResult {
        let relay = Relay::new(String::new(), Arc::new(SystemClock::new()));
        let (outbound, _inbound) = mpsc::channel(1);
        let registered = SessionEvent::Registered {
            worker_id: WorkerId::try_new("inst-follow-00000000-0000-4000-8000-000000000001")?,
            generation_id: WorkerId::try_new("inst-follow-00000000-0000-4000-8000-000000000002")?,
            keepalive_interval: Duration::from_secs(1),
            leader_epoch: None,
            small_blob_max_bytes: 4096,
            tree_resolve_max_bytes: 1024 * 1024,
            outbound: SessionOutbound::new(outbound),
        };
        let (ack, _acked) = oneshot::channel();
        let disconnected = SessionEvent::Disconnected { reason: None, ack };

        follow_session(Some(&relay), &registered);
        assert_eq!(relay.limit(), 4096);
        assert_eq!(relay.tree_limit(), 1024 * 1024);
        follow_session(Some(&relay), &disconnected);
        assert_eq!(relay.limit(), 0);
        assert_eq!(relay.tree_limit(), 0);
        follow_session(None, &registered);
        Ok(())
    }

    /// A session connects once: the relay's connection comes with it and dials on first use.
    #[tokio::test]
    async fn a_session_connect_dials_once_and_hands_the_relay_a_channel_that_dials_later()
    -> TestResult {
        let dials = Arc::new(AtomicUsize::new(0));
        let inner = {
            let dials = Arc::clone(&dials);
            move || {
                let dials = Arc::clone(&dials);
                async move {
                    dials.fetch_add(1, Ordering::SeqCst);
                    let channel = Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
                    Ok(ConnectedChannel {
                        channel: channel.clone(),
                        revoked: None,
                        relay: Some(channel),
                    })
                }
            }
        };
        let mut connector = ChannelCapturingConnector {
            inner,
            shared: Arc::new(Mutex::new(None)),
            relay: Some(Arc::new(Relay::new(
                String::new(),
                Arc::new(SystemClock::new()),
            ))),
        };

        connector.connect().await?;

        assert_eq!(dials.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[test]
    fn missing_inputs_produce_rich_worker_status() -> TestResult {
        run_gated(async {
            for kind in 0..3 {
                let tmp = TempDir::new()?;
                let root = tmp.path().canonicalize()?;
                let mut spec = test_spec(&root, WorkerLifetime::LongLived, kind == 1)?;
                spec.worker.tree_cache_min_files = NonZeroUsize::MIN;
                let content = Arc::new(MemoryContentStore::new());
                let actions = Arc::new(MemoryActionStore::new());
                let (action_digest, action_bytes, command) = seed_action_in_store(
                    &content,
                    WRITE_OUTPUT_CHILD,
                    Vec::new(),
                    Vec::new(),
                    vec![("input".to_owned(), Bytes::from_static(b"missing-input"))],
                )
                .await?;
                let missing_file = Digest::from_bytes(b"missing-input");
                let mut action = reapi::Action::decode(action_bytes)?;
                let directory = from_proto(action.input_root_digest.as_ref().ok_or("root")?)?;
                let missing = if kind == 0 {
                    let _ = content.remove(directory);
                    directory
                } else {
                    if kind == 1 {
                        let parent = reapi::Directory {
                            directories: vec![reapi::DirectoryNode {
                                name: "sub".to_owned(),
                                digest: Some(to_proto(&directory)?),
                            }],
                            ..Default::default()
                        };
                        let parent_digest = content.insert(Bytes::from(parent.encode_to_vec()));
                        action.input_root_digest = Some(to_proto(&parent_digest)?);
                    }
                    let _ = content.remove(missing_file);
                    missing_file
                };
                let (controller, mut sessions) = MockController::new();
                let (addr, server) = spawn_mock_server(controller, None).await?;
                let (stop_tx, stop_rx) = oneshot::channel();
                let worker = spawn_direct_worker(spec, content, actions, addr, stop_rx);
                let (mut session, _) = expect_register_and_ack(
                    &mut sessions,
                    "inst-e5-00000000-0000-4000-8000-000000000001",
                )
                .await?;
                let attempt = "00000000-0000-4000-8000-000000000101";
                session
                    .outbound_tx
                    .send(Ok(assign_frame(
                        attempt,
                        action_digest,
                        Some(Bytes::from(action.encode_to_vec())),
                        Some(command),
                        1024,
                    )?))
                    .await?;
                assert!(matches!(
                    next_non_keepalive(&mut session.inbound_rx).await?,
                    WorkerKind::Accept(_)
                ));
                let WorkerKind::Completed(completed) =
                    next_non_keepalive(&mut session.inbound_rx).await?
                else {
                    return Err("expected failed completion".into());
                };
                let Some(proto::completed::Outcome::Status(status)) = completed.outcome else {
                    return Err("expected rich status".into());
                };
                assert_eq!(gang_reapi::extract_missing_blobs(&status), vec![missing]);
                let fetch = completed
                    .input_fetch
                    .ok_or("failed staging omitted telemetry")?;
                assert_eq!(
                    fetch.remote_source,
                    i32::from(proto::InputFetchSource::Direct)
                );
                assert_eq!(fetch.remote_blobs, [0, 2, 1][kind]);
                let _ = stop_tx.send(());
                worker.await??;
                server.abort();
            }
            Ok(())
        })
    }

    #[test]
    fn spools_and_uploads_complete_output_beyond_old_truncation_limit() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
            let content = Arc::new(MemoryContentStore::new());
            let actions = Arc::new(MemoryActionStore::new());
            let length = 17 * 1024 * 1024 + 7;
            let (digest, action, command) = seed_action_in_store(
                &content,
                WRITE_OUTPUT_CHILD,
                vec![reapi::command::EnvironmentVariable {
                    name: "STDERR_BYTES".into(),
                    value: length.to_string(),
                }],
                vec!["result.txt".into()],
                Vec::new(),
            )
            .await?;
            let (controller, mut sessions) = MockController::new();
            let (addr, server) = spawn_mock_server(controller, None).await?;
            let (stop_tx, stop_rx) = oneshot::channel();
            let worker = spawn_direct_worker(
                spec.clone(),
                Arc::clone(&content),
                Arc::clone(&actions),
                addr,
                stop_rx,
            );
            let (mut session, _) = expect_register_and_ack(
                &mut sessions,
                "inst-e5-00000000-0000-4000-8000-000000000021",
            )
            .await?;
            let attempt = "00000000-0000-4000-8000-000000000888";
            session
                .outbound_tx
                .send(Ok(assign_frame(
                    attempt,
                    digest,
                    Some(action),
                    Some(command),
                    32 * 1024 * 1024,
                )?))
                .await?;
            let result = expect_accept_executed_completed(&mut session.inbound_rx, attempt).await?;
            let stderr = from_proto(
                result
                    .stderr_digest
                    .as_ref()
                    .ok_or("missing stderr digest")?,
            )?;
            let expected = Bytes::from(vec![b'x'; length]);
            assert_eq!(stderr, Digest::from_bytes(&expected));
            assert_eq!(content.get_bytes(stderr), Some(expected));
            assert_output_and_cached(&content, &actions, digest, &result).await?;
            assert!(
                !spec.work_directory.join(attempt).exists(),
                "attempt spool was not retired"
            );
            let _ = stop_tx.send(());
            worker.await??;
            server.abort();
            Ok(())
        })
    }

    #[test]
    fn disconnect_drains_old_process_before_replacement_registers() -> TestResult {
        run_gated(async {
            use tokio::io::AsyncReadExt as _;
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
            let readiness = TcpListener::bind("127.0.0.1:0").await?;
            let content = Arc::new(MemoryContentStore::new());
            let actions = Arc::new(MemoryActionStore::new());
            let (digest, action, command) = seed_action_in_store(
                &content,
                SLEEP_FOREVER_CHILD,
                vec![reapi::command::EnvironmentVariable {
                    name: "STARTED_SOCKET_ADDR".into(),
                    value: readiness.local_addr()?.to_string(),
                }],
                Vec::new(),
                Vec::new(),
            )
            .await?;
            let (controller, mut sessions) = MockController::new();
            let (addr, server) = spawn_mock_server(controller, None).await?;
            let (stop_tx, stop_rx) = oneshot::channel();
            let worker = spawn_direct_worker(spec.clone(), content, actions, addr, stop_rx);
            let (mut first, _) = expect_register_and_ack(
                &mut sessions,
                "inst-e5-00000000-0000-4000-8000-000000000022",
            )
            .await?;
            let attempt = "00000000-0000-4000-8000-000000000889";
            first
                .outbound_tx
                .send(Ok(assign_frame(
                    attempt,
                    digest,
                    Some(action),
                    Some(command),
                    128,
                )?))
                .await?;
            assert!(matches!(
                next_non_keepalive(&mut first.inbound_rx).await?,
                WorkerKind::Accept(_)
            ));
            let (mut ready, _) = readiness.accept().await?;
            let mut pid_bytes = [0; 4];
            ready.read_exact(&mut pid_bytes).await?;
            let pid = rustix::process::Pid::from_raw(i32::try_from(u32::from_le_bytes(pid_bytes))?)
                .ok_or("invalid child pid")?;
            drop(first);
            let (second, _) = expect_register_and_ack(
                &mut sessions,
                "inst-e5-00000000-0000-4000-8000-000000000023",
            )
            .await?;
            assert_eq!(
                rustix::process::test_kill_process(pid),
                Err(rustix::io::Errno::SRCH),
                "old process survived replacement registration"
            );
            assert!(
                !spec.work_directory.join(attempt).exists(),
                "old attempt directory survived replacement registration"
            );
            let _ = stop_tx.send(());
            worker.await??;
            drop(second);
            server.abort();
            Ok(())
        })
    }

    #[test]
    fn via_controller_uploads_outputs_and_caches_action_result() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let spec = test_spec(&root, WorkerLifetime::SingleUse, false)?;
            let content = Arc::new(MemoryContentStore::new());
            let actions = Arc::new(MemoryActionStore::new());
            let (action_digest, _, _) = seed_action_in_store(
                &content,
                WRITE_OUTPUT_CHILD,
                Vec::new(),
                vec!["result.txt".to_owned()],
                vec![("in.txt".to_owned(), Bytes::from_static(b"data"))],
            )
            .await?;

            let (controller, mut sessions) = MockController::new();
            let (addr, server) = spawn_mock_server(
                controller,
                Some((Arc::clone(&content), Arc::clone(&actions))),
            )
            .await?;

            let worker_handle = tokio::spawn({
                let spec = spec.clone();
                async move {
                    let worker = Worker::open(spec, SystemClock::new(), None).await?;
                    let worker = worker
                        .run::<_, MemoryContentStore, MemoryActionStore>(
                            WorkerStores::ViaController,
                            endpoint_connector(addr),
                            std::future::pending(),
                        )
                        .await?;
                    worker.close().await;
                    Ok::<_, WorkerError>(())
                }
            });

            let (mut session, reg) = expect_register_and_ack(
                &mut sessions,
                "inst-e5-00000000-0000-4000-8000-000000000002",
            )
            .await?;
            assert!(reg.single_use);
            assert_eq!(reg.max_inflight, 1);

            let attempt_1 = "00000000-0000-4000-8000-000000000201";
            session
                .outbound_tx
                .send(Ok(assign_frame(attempt_1, action_digest, None, None, 512)?))
                .await?;
            assert!(matches!(
                next_non_keepalive(&mut session.inbound_rx).await?,
                WorkerKind::Accept(_)
            ));

            let attempt_2 = "00000000-0000-4000-8000-000000000202";
            session
                .outbound_tx
                .send(Ok(assign_frame(attempt_2, action_digest, None, None, 512)?))
                .await?;

            let (mut saw_decline, mut saw_executed, mut saw_completed) = (false, false, false);
            for _ in 0..3 {
                match next_non_keepalive(&mut session.inbound_rx).await? {
                    WorkerKind::Decline(decline) => {
                        assert_eq!(decline.attempt, attempt_2);
                        assert_eq!(decline.reason, proto::DeclineReason::Draining as i32);
                        saw_decline = true;
                    }
                    WorkerKind::Executed(executed) => {
                        assert_eq!(executed.attempt, attempt_1);
                        assert_eq!(executed.exit_code, 0);
                        saw_executed = true;
                    }
                    WorkerKind::Completed(completed) => {
                        assert!(saw_executed, "Executed must arrive before Completed");
                        assert_eq!(completed.attempt, attempt_1);
                        let Some(proto::completed::Outcome::Result(res)) = completed.outcome else {
                            return Err("expected ActionResult".into());
                        };
                        assert_output_and_cached(&content, &actions, action_digest, &res).await?;
                        saw_completed = true;
                    }
                    other => return Err(format!("unexpected frame: {other:?}").into()),
                }
            }
            assert!(saw_decline && saw_executed && saw_completed);

            worker_handle.await??;
            assert!(!spec.work_directory.join(attempt_1).exists());
            assert!(
                !spec
                    .work_directory
                    .join(".graveyard")
                    .join(attempt_1)
                    .exists()
            );
            server.abort();
            Ok(())
        })
    }

    #[test]
    fn draining_and_disk_shortage_decline_cleanly() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
            let content = Arc::new(MemoryContentStore::new());
            let actions = Arc::new(MemoryActionStore::new());
            let (action_digest, action_bytes, cmd_bytes) = seed_action_in_store(
                &content,
                WRITE_OUTPUT_CHILD,
                Vec::new(),
                Vec::new(),
                Vec::new(),
            )
            .await?;

            let (controller, mut sessions) = MockController::new();
            let (addr, server) = spawn_mock_server(controller, None).await?;
            let (stop_tx, stop_rx) = oneshot::channel::<()>();
            let worker_handle = spawn_direct_worker(spec, content, actions, addr, stop_rx);

            let mut session = sessions.recv().await.ok_or("missing session")?;
            let _ = next_non_keepalive(&mut session.inbound_rx).await?;
            session
                .outbound_tx
                .send(Ok(registered_frame(
                    "inst-e5-00000000-0000-4000-8000-000000000003",
                )))
                .await?;

            session
                .outbound_tx
                .send(Ok(proto::ControllerMessage {
                    kind: Some(ControllerKind::SetDraining(proto::SetDraining {
                        draining: true,
                    })),
                }))
                .await?;
            let declined = "00000000-0000-4000-8000-000000000301";
            session
                .outbound_tx
                .send(Ok(assign_frame(
                    declined,
                    action_digest,
                    Some(action_bytes.clone()),
                    Some(cmd_bytes.clone()),
                    128,
                )?))
                .await?;
            let WorkerKind::Decline(decline) = next_non_keepalive(&mut session.inbound_rx).await?
            else {
                return Err("expected Decline(Draining)".into());
            };
            assert_eq!(decline.attempt, declined);
            assert_eq!(decline.reason, proto::DeclineReason::Draining as i32);

            session
                .outbound_tx
                .send(Ok(proto::ControllerMessage {
                    kind: Some(ControllerKind::SetDraining(proto::SetDraining {
                        draining: false,
                    })),
                }))
                .await?;
            let disk_declined = "00000000-0000-4000-8000-000000000302";
            session
                .outbound_tx
                .send(Ok(assign_frame(
                    disk_declined,
                    action_digest,
                    Some(action_bytes),
                    Some(cmd_bytes),
                    u64::MAX,
                )?))
                .await?;
            let WorkerKind::Decline(disk_decline) =
                next_non_keepalive(&mut session.inbound_rx).await?
            else {
                return Err("expected Decline(DiskShortage)".into());
            };
            assert_eq!(disk_decline.attempt, disk_declined);
            assert_eq!(
                disk_decline.reason,
                proto::DeclineReason::DiskShortage as i32
            );

            let _ = stop_tx.send(());
            worker_handle.await??;
            server.abort();
            Ok(())
        })
    }

    #[test]
    fn kill_terminates_running_attempt_and_retires_dir() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let mut spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
            spec.actions = Arc::new(ActionsConfig {
                kill_grace: NonZeroDuration::from_millis(80),
                ..ActionsConfig::default()
            });
            let content = Arc::new(MemoryContentStore::new());
            let actions = Arc::new(MemoryActionStore::new());
            let started_marker = root.join("child-started");
            let (action_digest, action_bytes, cmd_bytes) = seed_action_in_store(
                &content,
                SLEEP_FOREVER_CHILD,
                vec![reapi::command::EnvironmentVariable {
                    name: "STARTED_MARKER_FILE".to_owned(),
                    value: started_marker.to_string_lossy().into_owned(),
                }],
                Vec::new(),
                Vec::new(),
            )
            .await?;

            let (controller, mut sessions) = MockController::new();
            let (addr, server) = spawn_mock_server(controller, None).await?;
            let (stop_tx, stop_rx) = oneshot::channel::<()>();
            let worker_handle = spawn_direct_worker(spec.clone(), content, actions, addr, stop_rx);

            let mut session = sessions.recv().await.ok_or("missing session")?;
            let _ = next_non_keepalive(&mut session.inbound_rx).await?;
            session
                .outbound_tx
                .send(Ok(registered_frame(
                    "inst-e5-00000000-0000-4000-8000-000000000004",
                )))
                .await?;

            let kill_attempt = "00000000-0000-4000-8000-000000000303";
            session
                .outbound_tx
                .send(Ok(assign_frame(
                    kill_attempt,
                    action_digest,
                    Some(action_bytes),
                    Some(cmd_bytes),
                    128,
                )?))
                .await?;
            assert!(matches!(
                next_non_keepalive(&mut session.inbound_rx).await?,
                WorkerKind::Accept(_)
            ));
            for _ in 0..200 {
                if started_marker.exists() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(started_marker.exists(), "sleeping child never started");

            session
                .outbound_tx
                .send(Ok(proto::ControllerMessage {
                    kind: Some(ControllerKind::Kill(proto::Kill {
                        attempt: kill_attempt.to_owned(),
                        reason: proto::KillReason::Cancelled as i32,
                    })),
                }))
                .await?;

            let WorkerKind::Executed(executed) =
                next_non_keepalive(&mut session.inbound_rx).await?
            else {
                return Err("expected Executed after Kill".into());
            };
            assert_eq!(executed.attempt, kill_attempt);
            assert_eq!(
                executed.kill.as_ref().map(|k| k.reason),
                Some(proto::KillReason::Cancelled as i32)
            );

            let WorkerKind::Completed(completed) =
                next_non_keepalive(&mut session.inbound_rx).await?
            else {
                return Err("expected Completed after Kill".into());
            };
            assert_eq!(completed.attempt, kill_attempt);
            assert!(matches!(
                completed.outcome,
                Some(proto::completed::Outcome::Status(_))
            ));
            assert!(!spec.work_directory.join(kill_attempt).exists());

            let _ = stop_tx.send(());
            worker_handle.await??;
            server.abort();
            Ok(())
        })
    }

    struct RealKillTarget {
        session: MockSession,
        content: Arc<MemoryContentStore>,
        seq: u32,
        barrier_seq: u32,
        active: std::collections::HashSet<AttemptId>,
        buffered: HashMap<AttemptId, Vec<gang_testkit::kill_contract::Report>>,
        controls: HashMap<AttemptId, tokio::net::TcpStream>,
        pending_listeners: HashMap<AttemptId, TcpListener>,
        seen: Vec<AttemptId>,
    }

    impl RealKillTarget {
        fn new(session: MockSession, content: Arc<MemoryContentStore>) -> Self {
            Self {
                session,
                content,
                seq: 0,
                barrier_seq: 0,
                active: std::collections::HashSet::new(),
                buffered: HashMap::new(),
                controls: HashMap::new(),
                pending_listeners: HashMap::new(),
                seen: Vec::new(),
            }
        }

        fn next_attempt_id(&mut self) -> AttemptId {
            self.seq += 1;
            AttemptId::try_new(format!("00000000-0000-4000-8000-00000000a{:03x}", self.seq))
                .expect("valid attempt id")
        }

        fn next_barrier_id(&mut self) -> String {
            self.barrier_seq += 1;
            format!("00000000-0000-4000-8000-00000000b{:03x}", self.barrier_seq)
        }

        async fn dispatch_child(&mut self) -> (AttemptId, TcpListener) {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind control socket");
            let addr = listener.local_addr().expect("control socket addr");
            let (action_digest, action_bytes, cmd_bytes) = seed_action_in_store(
                &self.content,
                KILL_CONTRACT_CHILD,
                vec![reapi::command::EnvironmentVariable {
                    name: "CONTROL_SOCKET_ADDR".to_owned(),
                    value: addr.to_string(),
                }],
                Vec::new(),
                Vec::new(),
            )
            .await
            .expect("seed kill contract action");
            let attempt = self.next_attempt_id();
            self.session
                .outbound_tx
                .send(Ok(assign_frame(
                    attempt.as_str(),
                    action_digest,
                    Some(action_bytes),
                    Some(cmd_bytes),
                    128,
                )
                .expect("assign frame")))
                .await
                .expect("send Assign");
            self.active.insert(attempt.clone());
            self.seen.push(attempt.clone());
            (attempt, listener)
        }

        fn record_frame(&mut self, kind: WorkerKind) -> Option<(AttemptId, bool)> {
            use gang_testkit::kill_contract::{ExecutionStop, Outcome, Report};

            match kind {
                WorkerKind::Accept(accept) => {
                    let id = AttemptId::try_new(accept.attempt).expect("valid Accept attempt id");
                    self.buffered
                        .entry(id.clone())
                        .or_default()
                        .push(Report::Accepted);
                    Some((id, false))
                }
                WorkerKind::Executed(executed) => {
                    let id =
                        AttemptId::try_new(executed.attempt.clone()).expect("valid Executed id");
                    let stop = match crate::worker_service::decode_executed_termination(&executed)
                        .expect("valid Executed termination")
                    {
                        gang_scheduler::Termination::Exited => ExecutionStop::Exited,
                        gang_scheduler::Termination::Cancelled => {
                            ExecutionStop::Killed(gang_spi::KillTermination::Cancelled)
                        }
                        gang_scheduler::Termination::DeadlineExceeded => {
                            ExecutionStop::Killed(gang_spi::KillTermination::DeadlineExceeded)
                        }
                        gang_scheduler::Termination::Killed(cause) => {
                            panic!("unexpected resource kill in kill contract: {cause:?}")
                        }
                    };
                    self.buffered
                        .entry(id.clone())
                        .or_default()
                        .push(Report::Executed(stop));
                    Some((id, false))
                }
                WorkerKind::Completed(completed) => {
                    let id = AttemptId::try_new(completed.attempt).expect("valid Completed id");
                    let outcome = match completed.outcome {
                        Some(proto::completed::Outcome::Result(_)) => Outcome::Succeeded,
                        Some(proto::completed::Outcome::Status(status)) => {
                            Outcome::Failed(status.code)
                        }
                        None => panic!("Completed for {id} missing outcome"),
                    };
                    self.buffered
                        .entry(id.clone())
                        .or_default()
                        .push(Report::Completed(outcome));
                    self.active.remove(&id);
                    self.controls.remove(&id);
                    self.pending_listeners.remove(&id);
                    Some((id, true))
                }
                WorkerKind::KeepAlive(_)
                | WorkerKind::Register(_)
                | WorkerKind::GoingAway(_)
                | WorkerKind::Retired(_)
                | WorkerKind::Decline(_) => None,
            }
        }

        async fn flush_stream_barrier(&mut self) {
            let barrier = self.next_barrier_id();
            self.session
                .outbound_tx
                .send(Ok(proto::ControllerMessage {
                    kind: Some(ControllerKind::SetDraining(proto::SetDraining {
                        draining: true,
                    })),
                }))
                .await
                .expect("send SetDraining(true)");
            self.session
                .outbound_tx
                .send(Ok(assign_frame(
                    &barrier,
                    Digest::from_bytes(b"kill-contract-barrier"),
                    None,
                    None,
                    0,
                )
                .expect("barrier assign frame")))
                .await
                .expect("send barrier Assign");
            self.session
                .outbound_tx
                .send(Ok(proto::ControllerMessage {
                    kind: Some(ControllerKind::SetDraining(proto::SetDraining {
                        draining: false,
                    })),
                }))
                .await
                .expect("send SetDraining(false)");
            loop {
                let kind = next_non_keepalive(&mut self.session.inbound_rx)
                    .await
                    .expect("wait for barrier Decline");
                if let WorkerKind::Decline(decline) = &kind
                    && decline.attempt == barrier
                {
                    break;
                }
                let _ = self.record_frame(kind);
            }
        }
    }

    impl gang_testkit::kill_contract::KillTarget for RealKillTarget {
        async fn start(&mut self) -> AttemptId {
            use tokio::io::AsyncReadExt as _;

            let (attempt, listener) = self.dispatch_child().await;
            loop {
                let kind = next_non_keepalive(&mut self.session.inbound_rx)
                    .await
                    .expect("wait for Accept");
                match kind {
                    WorkerKind::Accept(accept) if accept.attempt == attempt.as_str() => break,
                    other => {
                        let _ = self.record_frame(other);
                    }
                }
            }
            let (mut stream, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
                .await
                .expect("child connects within 10s")
                .expect("accept child control socket");
            let mut ready = [0_u8; 1];
            tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut ready))
                .await
                .expect("child signals readiness within 10s")
                .expect("read child readiness byte");
            assert_eq!(&ready, b"r");
            self.controls.insert(attempt.clone(), stream);
            attempt
        }

        async fn assign(&mut self) -> AttemptId {
            let (attempt, listener) = self.dispatch_child().await;
            self.pending_listeners.insert(attempt.clone(), listener);
            attempt
        }

        async fn kill(&mut self, attempt: &AttemptId, reason: gang_spi::KillReason) {
            self.session
                .outbound_tx
                .send(Ok(proto::ControllerMessage {
                    kind: Some(ControllerKind::Kill(proto::Kill {
                        attempt: attempt.as_str().to_owned(),
                        reason: crate::actor::map_kill_reason(reason) as i32,
                    })),
                }))
                .await
                .expect("send Kill");
        }

        async fn exit(&mut self, attempt: &AttemptId) {
            use tokio::io::AsyncWriteExt as _;

            let mut stream = self
                .controls
                .remove(attempt)
                .expect("running attempt has a control socket");
            stream
                .write_all(b"x")
                .await
                .expect("release child to exit cleanly");
            let _ = stream.shutdown().await;
        }

        fn stranger(&mut self) -> AttemptId {
            AttemptId::try_new("00000000-0000-4000-8000-00000000f000")
                .expect("valid stranger attempt id")
        }

        async fn reports(
            &mut self,
            attempt: &AttemptId,
        ) -> Vec<gang_testkit::kill_contract::Report> {
            while self.active.contains(attempt) {
                let kind = next_non_keepalive(&mut self.session.inbound_rx)
                    .await
                    .expect("wait for Completed");
                let _ = self.record_frame(kind);
            }
            self.flush_stream_barrier().await;
            self.buffered.remove(attempt).unwrap_or_default()
        }
    }

    #[test]
    fn worker_satisfies_kill_contract() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let mut spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
            spec.actions = Arc::new(ActionsConfig {
                kill_grace: NonZeroDuration::from_millis(80),
                ..ActionsConfig::default()
            });
            let content = Arc::new(MemoryContentStore::new());
            let actions = Arc::new(MemoryActionStore::new());
            let (controller, mut sessions) = MockController::new();
            let (addr, server) = spawn_mock_server(controller, None).await?;
            let (stop_tx, stop_rx) = oneshot::channel::<()>();
            let worker_handle =
                spawn_direct_worker(spec.clone(), Arc::clone(&content), actions, addr, stop_rx);

            let mut session = sessions.recv().await.ok_or("missing session")?;
            let _ = next_non_keepalive(&mut session.inbound_rx).await?;
            session
                .outbound_tx
                .send(Ok(registered_frame(
                    "inst-e5-00000000-0000-4000-8000-000000000005",
                )))
                .await?;

            let mut target = RealKillTarget::new(session, content);
            gang_testkit::kill_contract::kill_contract(&mut target).await;
            let seen = target.seen.clone();
            drop(target);

            let _ = stop_tx.send(());
            worker_handle.await??;
            server.abort();
            for attempt in seen {
                assert!(
                    !spec.work_directory.join(attempt.as_str()).exists(),
                    "work dir for {attempt} was not retired"
                );
            }
            Ok(())
        })
    }

    #[test]
    fn rehome_waits_for_active_attempts_and_opens_new_session() -> TestResult {
        run_gated(async {
            let tmp = TempDir::new()?;
            let root = tmp.path().canonicalize()?;
            let spec = test_spec(&root, WorkerLifetime::LongLived, false)?;
            let content = Arc::new(MemoryContentStore::new());
            let actions = Arc::new(MemoryActionStore::new());
            let (action_digest, action_bytes, cmd_bytes) = seed_action_in_store(
                &content,
                WRITE_OUTPUT_CHILD,
                Vec::new(),
                vec!["result.txt".to_owned()],
                Vec::new(),
            )
            .await?;

            let (controller, mut sessions) = MockController::new();
            let (addr, server) = spawn_mock_server(controller, None).await?;
            let (stop_tx, stop_rx) = oneshot::channel::<()>();
            let connect_count = Arc::new(AtomicUsize::new(0));
            let uri = format!("http://{addr}");
            let connector = {
                let connect_count = Arc::clone(&connect_count);
                move || {
                    let uri = uri.clone();
                    let count = Arc::clone(&connect_count);
                    async move {
                        count.fetch_add(1, Ordering::SeqCst);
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
            };

            let worker_handle = tokio::spawn(async move {
                let worker = Worker::open(spec, SystemClock::new(), None).await?;
                let worker = worker
                    .run(
                        WorkerStores::Direct { content, actions },
                        connector,
                        async move {
                            let _ = stop_rx.await;
                        },
                    )
                    .await?;
                worker.close().await;
                Ok::<_, WorkerError>(())
            });

            let (first_session, _) = expect_register_and_ack(
                &mut sessions,
                "inst-e5-00000000-0000-4000-8000-000000000010",
            )
            .await?;
            first_session
                .outbound_tx
                .send(Ok(proto::ControllerMessage {
                    kind: Some(ControllerKind::Rehome(proto::Rehome {})),
                }))
                .await?;

            let (mut second_session, _) = expect_register_and_ack(
                &mut sessions,
                "inst-e5-00000000-0000-4000-8000-000000000011",
            )
            .await?;
            assert!(connect_count.load(Ordering::SeqCst) >= 2);
            let attempt = "00000000-0000-4000-8000-000000000401";
            second_session
                .outbound_tx
                .send(Ok(assign_frame(
                    attempt,
                    action_digest,
                    Some(action_bytes),
                    Some(cmd_bytes),
                    256,
                )?))
                .await?;

            assert!(matches!(
                next_non_keepalive(&mut second_session.inbound_rx).await?,
                WorkerKind::Accept(_)
            ));
            assert!(matches!(
                next_non_keepalive(&mut second_session.inbound_rx).await?,
                WorkerKind::Executed(_)
            ));
            assert!(matches!(
                next_non_keepalive(&mut second_session.inbound_rx).await?,
                WorkerKind::Completed(_)
            ));

            let _ = stop_tx.send(());
            worker_handle.await??;
            server.abort();
            Ok(())
        })
    }

    #[test]
    fn effective_action_timeout_honors_client_below_cap_and_clamps_above() {
        let cap = Duration::from_hours(1);
        assert_eq!(effective_action_timeout(None, cap), cap);
        assert_eq!(
            effective_action_timeout(
                Some(&prost_types::Duration {
                    seconds: 0,
                    nanos: 0
                }),
                cap
            ),
            cap
        );
        assert_eq!(
            effective_action_timeout(
                Some(&prost_types::Duration {
                    seconds: 300,
                    nanos: 0
                }),
                cap
            ),
            Duration::from_mins(5)
        );
        assert_eq!(
            effective_action_timeout(
                Some(&prost_types::Duration {
                    seconds: 7200,
                    nanos: 0
                }),
                cap
            ),
            cap
        );
    }

    /// One collection's `gang.worker.cas.reservation_refusals` points: attributes and value.
    type RefusalPoints = Vec<(Vec<KeyValue>, u64)>;

    /// Refusal points exported per collection.
    #[derive(Clone, Default)]
    struct RefusalExports(Arc<Mutex<Vec<RefusalPoints>>>);

    impl opentelemetry_sdk::metrics::exporter::PushMetricExporter for RefusalExports {
        async fn export(
            &self,
            metrics: &opentelemetry_sdk::metrics::data::ResourceMetrics,
        ) -> opentelemetry_sdk::error::OTelSdkResult {
            use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ScopeMetrics};

            let mut points = Vec::new();
            for metric in metrics.scope_metrics().flat_map(ScopeMetrics::metrics) {
                if metric.name() != "gang.worker.cas.reservation_refusals" {
                    continue;
                }
                let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
                    panic!("reservation refusals are a u64 sum");
                };
                assert!(sum.is_monotonic());
                assert_eq!(
                    sum.temporality(),
                    opentelemetry_sdk::metrics::Temporality::Delta
                );
                points.extend(
                    sum.data_points()
                        .map(|point| (point.attributes().cloned().collect(), point.value())),
                );
            }
            self.0.lock().push(points);
            Ok(())
        }

        fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
            Ok(())
        }

        fn shutdown_with_timeout(&self, _: Duration) -> opentelemetry_sdk::error::OTelSdkResult {
            Ok(())
        }

        fn temporality(&self) -> opentelemetry_sdk::metrics::Temporality {
            opentelemetry_sdk::metrics::Temporality::LowMemory
        }
    }

    #[tokio::test]
    async fn reservation_refusal_exports_one_counter_increment_with_its_reason() -> TestResult {
        use opentelemetry::metrics::MeterProvider as _;

        let exports = RefusalExports::default();
        let provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_reader(
                opentelemetry_sdk::metrics::PeriodicReader::builder(exports.clone())
                    .with_interval(Duration::from_hours(1))
                    .build(),
            )
            .build();
        let metrics = register_admission_metrics(&provider.meter("gang.worker.cas"));
        let dir = TempDir::new()?;
        let cas = DiskCas::open_with_admission_metrics(
            dir.path().join("cas"),
            4,
            ScratchLedger::new(dir.path().to_path_buf()),
            metrics,
        )
        .await?;
        let blob = b"larger-than-the-resident-budget";
        let outcome = cas
            .write_with_mode(
                Digest::from_bytes(blob),
                BlobStream::from_bytes(Bytes::from_static(blob)),
                false,
            )
            .await?;
        assert_eq!(outcome, gang_cas::WriteOutcome::Bypassed);
        provider.force_flush()?;
        provider.force_flush()?;
        assert_eq!(
            *exports.0.lock(),
            [
                vec![(vec![KeyValue::new("reason", "oversized")], 1)],
                vec![]
            ],
            "one refusal exports one increment in its interval and nothing afterwards"
        );
        Ok(())
    }
}
