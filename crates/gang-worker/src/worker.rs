//! The `gang worker` run loop: describes and opens the worker once, then runs it generation by
//! generation until shutdown, preemption, or the scheduler's worker returns.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use gang_clock::{Clock, Timestamp};
use gang_config::{InputTrees, PluginSet, SandboxFile, SandboxSelection, WorkerConfig};
use gang_os::DirectoryLock;
use gang_spi::{
    ActionLimitsPort, CacheStorePort, CapabilityProbe, ClientTls, ContentStore, NodeLifecyclePort,
    PluginContext, PortError, ProvisionerPort, SchedulerPort, SchedulerWorker, ScratchVolumePort,
    StoreAccess, WorkerEvacuation, WorkerSpec, WorkerStores, WorkerTls, WorkloadCredentialPort,
};
use gang_types::ActionEnvironment;

/// Local sandbox identity and read-only tree capability produced by `build_sandbox`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxInfo {
    /// Action environment identity reported by the selected sandbox.
    pub environment: ActionEnvironment,
    /// Whether the selected sandbox isolates cached trees from action writes.
    pub supports_tree_cache: bool,
    /// Whether the sandbox supports lazy input mounts.
    pub supports_lazy_inputs: bool,
}

use crate::credentials::Enroller;
use crate::deployment::{WorkerDeployment, WorkerParts, WorkerSettings};
use crate::errors::WorkerError;
use crate::layout::{IdentityFiles, Layout};
use crate::programs::resolve_program;
use crate::transport::{ServerCaSource, Transport};

/// Runs the worker until `shutdown` completes, a preemption notice's grace period ends, or
/// the scheduler's worker returns. Shutdown and preemption end the run at any point after the
/// node serves, including while the server CA is fetched or the first enrollment is retried.
///
/// The worker is opened once for the lifetime of the process (holding the exclusive fast-CAS
/// lock, local caches, and graveyard across renewals) and runs one generation per credential set.
/// When its certificate reaches the refresh point, the next credentials are obtained while the
/// current generation keeps running, into a directory of their own; the current generation is
/// stopped and drained only once they are in place, then the next generation starts on the same
/// opened worker. The previous generation's files are removed after the switch; the running
/// generation's files are never touched.
///
/// A parked node (see [`NodeLifecyclePort::parked`]) waits and does nothing: nothing is read,
/// mounted, fetched, enrolled or registered until the provisioner stops parking it. `shutdown` still
/// ends the wait.
/// `build_limits` receives the context of the rendered sandbox file after the worker installs its
/// multicall entrypoints beside that file.
///
/// # Errors
///
/// [`WorkerError::NoFleet`] when no fleet has the name of the instance's fleet;
/// [`WorkerError::IsaMismatch`] when that fleet is configured for another instruction set;
/// [`WorkerError::FleetDiskUnavailable`] when the scratch volume leaves the actions less disk
/// than the fleet declares;
/// [`WorkerError::MemoryReserveExhausted`] when the memory reserve leaves no physical memory;
/// [`WorkerError::MemoryBelowMinimum`] when action memory is below the minimum reservation;
/// [`WorkerError::Config`] when the sandbox file cannot be rendered;
/// [`WorkerError::SandboxProgram`] when a sandbox program does not resolve to an executable
/// file;
/// [`WorkerError::EnvironmentMismatch`] when the local sandbox differs from this worker
/// generation's configured launch identity;
/// [`WorkerError::Port`] or [`WorkerError::Io`] when the instance cannot be prepared;
/// [`WorkerError::Enroll`] when enrollment cannot be retried within its deadline;
/// [`WorkerError::ServerCa`] when the server-only transport's CA certificate cannot be obtained;
/// [`WorkerError::ExpiredCertificate`] when issued credentials have already expired;
/// [`WorkerError::Scheduler`] when the scheduler's worker fails.
pub async fn run<D: WorkerDeployment, P: PluginSet>(
    parts: WorkerParts<D>,
    settings: WorkerSettings<P>,
    build_limits: impl FnOnce(P::Limits, &PluginContext<'_>) -> Result<D::Limits, PortError>,
    build_sandbox: impl FnOnce(P::SandboxKey, &mut P::Sandbox) -> Result<SandboxInfo, PortError>,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), WorkerError> {
    let WorkerParts {
        provisioner,
        cache,
        capabilities,
        scheduler,
        clock,
        transport,
    } = parts;
    let interval = settings.worker.lifecycle_poll_interval.get();
    tokio::pin!(shutdown);
    tokio::select! {
        biased;
        () = requested(shutdown.as_mut()) => return Ok(()),
        () = wait_until_serving(&provisioner, &clock, interval) => {}
    }
    let (plan, _limits, fast_cas_lock) = describe::<D, P>(
        &provisioner,
        &cache,
        &capabilities,
        settings,
        build_limits,
        build_sandbox,
    )
    .await?;
    let stores = plan.stores.clone();
    let result = run_described::<D>(
        &provisioner,
        &scheduler,
        &clock,
        &transport,
        plan,
        fast_cas_lock,
        shutdown,
    )
    .await;
    shutdown_stores(&stores).await;
    result
}

async fn run_described<D: WorkerDeployment>(
    provisioner: &D::Provisioner,
    scheduler: &D::Scheduler,
    clock: &D::Clock,
    transport: &Transport<D::Enroller, D::ServerCa>,
    mut plan: PreparedPlan<D>,
    fast_cas_lock: DirectoryLock,
    mut shutdown: Pin<&mut (impl Future<Output = ()> + Send)>,
) -> Result<(), WorkerError> {
    let (evacuation, pending_evacuation) = tokio::sync::watch::channel(None);
    plan.spec.evacuation = Some(pending_evacuation);
    let mut generation = tokio::select! {
        biased;
        () = requested(shutdown.as_mut()) => return Ok(()),
        () = preemption(provisioner, clock, &plan, &evacuation) => return Ok(()),
        generation = async {
            match transport {
                Transport::Plain => Ok::<_, WorkerError>(Generation::Plain),
                Transport::ServerOnly(source) => Ok(Generation::ServerOnly(
                    source
                        .server_ca()
                        .await?
                        .map(|ca| plan.layout.write_server_ca(&ca))
                        .transpose()?,
                )),
                Transport::Mutual(enroller) => Ok(Generation::Mutual {
                    enroller,
                    current: first_tls::<D>(&plan, provisioner, enroller, clock).await?,
                }),
            }
        } => generation?,
    };
    let mut worker = scheduler
        .open_worker(&plan.spec, Some(fast_cas_lock))
        .await
        .map_err(WorkerError::Scheduler)?;
    loop {
        let tls = match &generation {
            Generation::Plain => WorkerTls::Plain,
            Generation::ServerOnly(server_ca) => WorkerTls::ServerOnly {
                server_ca: server_ca.as_deref(),
            },
            Generation::Mutual { current, .. } => WorkerTls::Mutual(ClientTls {
                certificate: &current.files.certificate,
                private_key: &current.files.private_key,
                server_ca: &current.files.server_ca,
            }),
        };
        let mut end = None;
        let stop = async {
            end = Some(tokio::select! {
                biased;
                () = requested(shutdown.as_mut()) => End::Shutdown,
                () = preemption(provisioner, clock, &plan, &evacuation) => End::Preempted,
                next = async {
                    match &generation {
                        Generation::Mutual { enroller, current } =>
                            renew::<D>(&plan, provisioner, enroller, clock, current).await,
                        Generation::Plain | Generation::ServerOnly(_) => std::future::pending().await,
                    }
                } => End::Renewed(next),
            });
        };
        worker = worker
            .run(plan.stores.clone(), tls, stop)
            .await
            .map_err(WorkerError::Scheduler)?;
        match end {
            None | Some(End::Shutdown | End::Preempted) => {
                worker.close().await;
                return Ok(());
            }
            Some(End::Renewed(Err(error))) => {
                worker.close().await;
                return Err(error);
            }
            Some(End::Renewed(Ok(next))) => {
                if let Generation::Mutual { current, .. } = &mut generation {
                    let previous = std::mem::replace(current, next);
                    if let Err(error) = plan.layout.remove_credentials(&previous.files) {
                        tracing::warn!(error = %gang_types::error_chain(&error), "removing the previous generation's credentials failed");
                    }
                }
                let stop_now = tokio::select! {
                    biased;
                    () = requested(shutdown.as_mut()) => true,
                    () = std::future::ready(()) => false,
                };
                if stop_now {
                    worker.close().await;
                    return Ok(());
                }
                tracing::info!("worker certificate renewed; starting a new generation");
            }
        }
    }
}

async fn shutdown_stores<C: ContentStore, A>(stores: &WorkerStores<C, A>) {
    if let WorkerStores::Direct { content, .. } = stores {
        content.shutdown().await;
    }
}

/// Completes once `shutdown` does, logging that the worker stops.
async fn requested(shutdown: Pin<&mut impl Future<Output = ()>>) {
    shutdown.await;
    tracing::info!("worker shutdown requested");
}

/// Connection security and credentials for the active worker generation.
enum Generation<'a, E> {
    /// No TLS.
    Plain,
    /// Server authentication, optionally with a custom CA file.
    ServerOnly(Option<std::path::PathBuf>),
    /// Enrolled mutual TLS credentials and their enroller.
    Mutual { enroller: &'a E, current: Tls },
}

/// The event that requested a running generation to stop.
enum End {
    /// Shutdown was requested.
    Shutdown,
    /// The preemption grace period ended.
    Preempted,
    /// Renewal completed, successfully or otherwise.
    Renewed(Result<Tls, WorkerError>),
}

/// The values of a worker that do not change between generations.
struct Plan<C, A> {
    layout: Layout,
    worker: WorkerConfig,
    spec: WorkerSpec,
    stores: WorkerStores<C, A>,
}

type PreparedPlan<D> = Plan<
    <<D as WorkerDeployment>::Cache as CacheStorePort>::Content,
    <<D as WorkerDeployment>::Cache as CacheStorePort>::Actions,
>;

/// Describes the worker: its identity and sizing, its prepared scratch volume, its rendered
/// sandbox file, its limits and its stores.
///
/// Each sandbox program is resolved on the worker's `PATH` before the sandbox file is rendered,
/// so the file names absolute canonical programs; a program that does not resolve fails the
/// description.
///
/// The fast CAS is sized from the free space at mount plus what the worker's own fast CAS
/// directory already holds, because that content is reclaimable. A restart therefore keeps the
/// budget of a cold start instead of shrinking it by the cache it inherited.
/// A scratch volume that leaves the actions less than the fleet's `disk_per_instance` stops
/// the worker before it enrolls.
///
/// The limits are returned so the caller keeps them alive for the whole run.
async fn describe<D: WorkerDeployment, P: PluginSet>(
    provisioner: &D::Provisioner,
    cache: &D::Cache,
    capabilities: &D::Capabilities,
    settings: WorkerSettings<P>,
    build_limits: impl FnOnce(P::Limits, &PluginContext<'_>) -> Result<D::Limits, PortError>,
    build_sandbox: impl FnOnce(P::SandboxKey, &mut P::Sandbox) -> Result<SandboxInfo, PortError>,
) -> Result<(PreparedPlan<D>, Option<D::Limits>, DirectoryLock), WorkerError> {
    let WorkerSettings {
        fleets,
        actions,
        worker,
        mut sandbox,
        mut execution,
        controller_endpoints,
        limits,
        executable,
        search_path,
    } = settings;
    let identity = provisioner.identity().await?;
    let fleet = fleets
        .by_name(&identity.fleet)
        .ok_or_else(|| WorkerError::NoFleet(identity.fleet.clone()))?;
    check_isa(&identity, fleet.isa)?;
    check_capabilities(capabilities, &identity, &fleet.actions)?;
    let lifetime = provisioner.worker_lifetime();
    let volume = provisioner.mount(&identity.instance).await?;
    let layout = Layout::new(&volume.path);
    let sandbox_info = prepare_sandbox(
        &mut sandbox,
        fleet.sandbox,
        &search_path,
        &identity.fleet,
        &fleet.action_environment,
        build_sandbox,
    )?;
    let bind_trees = bind_trees(execution.input_trees, &sandbox_info)?;
    let network_granted = fleet
        .actions
        .grants
        .contains(&gang_types::Capability::Network);
    if !network_granted {
        execution.egress = None;
    }
    let file = SandboxFile::<P> {
        work_directory: gang_types::AbsolutePathBuf::try_new(layout.work_directory())
            .map_err(|error| WorkerError::Config(error.to_string()))?,
        selected: fleet.sandbox,
        sandbox,
        execution,
        actions: fleet.actions.clone(),
        controller_endpoints: if network_granted {
            controller_endpoints
        } else {
            Box::default()
        },
        limits,
    };
    let text = file
        .to_toml()
        .map_err(|error| WorkerError::Config(error.to_string()))?;
    let fast_cas_lock = layout.lock_fast_cas()?;
    layout.prepare(&text, &executable)?;
    let volume = provisioner.mount(&identity.instance).await?;
    let fast_cas_budget = fast_cas_budget(
        &layout,
        &worker,
        volume.capacity,
        &identity.fleet,
        fleet.disk_per_instance.get(),
    )?;
    let limits = build_installed_limits(&layout, file.limits, build_limits)?;
    let reserve = actions.memory.reserve.get();
    let (memory_pool, capacity) =
        prepare_memory_pool(limits.as_ref(), reserve, actions.memory.min_reservation).await?;
    let mut properties = fleet.properties.clone();
    properties.set_action_environment(&sandbox_info.environment);
    properties.set_memory_capacity(capacity);
    let stores = worker_stores(cache)?;
    let spec = WorkerSpec {
        actions,
        input_trees: file.execution.input_trees,
        memory_pool,
        instance: identity.instance,
        instance_type: identity.instance_type,
        properties,
        lifetime,
        work_directory: layout.work_directory(),
        retirement_marker: Some(layout.retirement_marker()),
        evacuation: None,
        fast_cas_directory: layout.fast_cas_directory(),
        fast_cas_budget,
        trees_directory: bind_trees.then(|| layout.trees_directory()),
        entrypoint: layout.entrypoint(),
    };
    let plan = Plan {
        layout,
        worker,
        spec,
        stores,
    };
    Ok((plan, limits, fast_cas_lock))
}

/// The stores the worker reaches: opened itself, or through the controller.
fn worker_stores<C: CacheStorePort>(
    cache: &C,
) -> Result<WorkerStores<C::Content, C::Actions>, WorkerError> {
    Ok(match cache.worker_access() {
        StoreAccess::Direct => WorkerStores::Direct {
            content: Arc::new(cache.content_store()?),
            actions: Arc::new(cache.action_store()?),
        },
        StoreAccess::ViaController => WorkerStores::ViaController,
    })
}

fn bind_trees(input_trees: InputTrees, sandbox: &SandboxInfo) -> Result<bool, WorkerError> {
    if input_trees == InputTrees::Lazy && !sandbox.supports_lazy_inputs {
        return Err(WorkerError::Config(
            "lazy input trees require Linux bubblewrap".to_owned(),
        ));
    }
    Ok(sandbox.supports_tree_cache && input_trees == InputTrees::Bind)
}

/// Resolves and pins the selected sandbox before checking its local identity.
fn prepare_sandbox<S: SandboxSelection>(
    sandbox: &mut S,
    key: S::Key,
    search_path: &std::ffi::OsStr,
    fleet: &gang_types::FleetName,
    configured: &ActionEnvironment,
    build_sandbox: impl FnOnce(S::Key, &mut S) -> Result<SandboxInfo, PortError>,
) -> Result<SandboxInfo, WorkerError> {
    sandbox.try_for_each_program(key, |program| {
        *program = resolve_program(program.as_path(), search_path)?;
        Ok::<(), WorkerError>(())
    })?;
    sandbox.try_for_each_root(key, |root| {
        let canonical = std::fs::canonicalize(root.as_path()).map_err(|error| {
            gang_os::PathIo::new("canonicalize sandbox root", root.as_path(), error)
        })?;
        *root = gang_types::AbsolutePathBuf::try_new(canonical)
            .map_err(|error| WorkerError::Config(error.to_string()))?;
        Ok::<(), WorkerError>(())
    })?;
    let info = build_sandbox(key, sandbox)?;
    if &info.environment != configured {
        return Err(WorkerError::EnvironmentMismatch {
            fleet: fleet.clone(),
            configured: configured.clone(),
            actual: info.environment,
        });
    }
    Ok(info)
}

/// Proves every capability the fleet grants on this node, so a grant the hardware does not back
/// stops the worker before it registers.
fn check_capabilities(
    probe: &impl CapabilityProbe,
    identity: &gang_spi::InstanceIdentity,
    actions: &gang_types::FleetActionPolicy,
) -> Result<(), WorkerError> {
    for &capability in &actions.grants {
        probe
            .probe(capability)
            .map_err(|failure| WorkerError::CapabilityUnavailable {
                fleet: identity.fleet.clone(),
                capability,
                instance_type: identity.instance_type.clone(),
                cause: failure.cause,
            })?;
    }
    Ok(())
}

fn check_isa(
    identity: &gang_spi::InstanceIdentity,
    configured: gang_types::Isa,
) -> Result<(), WorkerError> {
    if configured != identity.isa {
        return Err(WorkerError::IsaMismatch {
            fleet: identity.fleet.clone(),
            configured,
            actual: identity.isa,
        });
    }
    Ok(())
}

fn fast_cas_budget(
    layout: &Layout,
    worker: &WorkerConfig,
    capacity: gang_types::Bytes,
    fleet: &gang_types::FleetName,
    declared: gang_types::Bytes,
) -> Result<gang_types::Bytes, WorkerError> {
    let cached = gang_os::fs::usage(&layout.fast_cas_directory())?;
    let scratch = capacity.saturating_add(cached);
    let budget = worker.fast_cas_percent.of_bytes(scratch);
    let measured = scratch.saturating_sub(budget);
    if measured < declared {
        return Err(WorkerError::FleetDiskUnavailable {
            fleet: fleet.clone(),
            declared,
            measured,
        });
    }
    Ok(budget)
}

fn build_installed_limits<S, L>(
    layout: &Layout,
    config: Option<S>,
    build: impl FnOnce(S, &PluginContext<'_>) -> Result<L, PortError>,
) -> Result<Option<L>, PortError> {
    let context = PluginContext {
        config_path: &layout.sandbox_file(),
    };
    config.map(|config| build(config, &context)).transpose()
}

async fn prepare_memory_pool<L: ActionLimitsPort>(
    limits: Option<&L>,
    reserve: gang_types::Bytes,
    minimum: gang_config::MinReservation,
) -> Result<(Option<gang_spi::ActionMemoryPool>, gang_types::NonZeroBytes), WorkerError> {
    let memory_pool = match limits {
        Some(limits) => limits.prepare(reserve).await?,
        None => None,
    };
    let capacity = if let Some(pool) = &memory_pool {
        pool.capacity
    } else {
        let physical = gang_os::physical_memory().map_err(PortError::backend)?;
        gang_types::NonZeroBytes::new(physical.saturating_sub(reserve))
            .ok_or(WorkerError::MemoryReserveExhausted { physical, reserve })?
    };
    if capacity.get() < minimum.get() {
        return Err(WorkerError::MemoryBelowMinimum {
            capacity: capacity.get(),
            minimum: minimum.get(),
        });
    }
    Ok((memory_pool, capacity))
}

/// The TLS material of one generation: the files the worker reads, when to refresh them, and
/// when the certificate expires.
struct Tls {
    /// The generation number: the first is `0`, and each renewal takes the next.
    generation: u64,
    files: IdentityFiles,
    refresh: Duration,
    not_after: Timestamp,
}

/// Obtains the credentials of `generation`: a workload proof, enrollment, and the identity files
/// written into that generation's own directory.
async fn acquire<D: WorkerDeployment>(
    plan: &PreparedPlan<D>,
    provisioner: &D::Provisioner,
    enroller: &D::Enroller,
    clock: &D::Clock,
    generation: u64,
) -> Result<Tls, WorkerError> {
    let credentials = enroller
        .enroll(provisioner.workload_credential().await?)
        .await?;
    let now = clock.wall();
    if credentials.not_after <= now {
        return Err(WorkerError::ExpiredCertificate {
            not_after: credentials.not_after,
        });
    }
    let refresh = plan
        .worker
        .certificate_refresh_percent
        .of_duration(credentials.not_after.saturating_duration_since(now));
    let files = plan.layout.write_credentials(generation, &credentials)?;
    Ok(Tls {
        generation,
        files,
        refresh,
        not_after: credentials.not_after,
    })
}

/// How long to wait before retrying after `error`: the wait the server asked for with a refusal
/// for now, or `interval` when the failure carries none.
fn retry_wait(error: &WorkerError, interval: Duration) -> Duration {
    match error {
        WorkerError::Enroll(error) => error.retry().and_then(|retry| retry.after),
        _ => None,
    }
    .unwrap_or(interval)
}

/// Obtains the first generation's TLS material, before any worker runs.
///
/// A refusal for now (rate limited or temporarily unavailable) is retried only if the retry can
/// start by the enrollment deadline. Every other failure is returned at once.
async fn first_tls<D: WorkerDeployment>(
    plan: &PreparedPlan<D>,
    provisioner: &D::Provisioner,
    enroller: &D::Enroller,
    clock: &D::Clock,
) -> Result<Tls, WorkerError> {
    let started = clock.monotonic();
    let tls = loop {
        match acquire::<D>(plan, provisioner, enroller, clock, 0).await {
            Ok(tls) => break tls,
            Err(error) => {
                let retryable = matches!(
                    &error,
                    WorkerError::Enroll(enroll) if enroll.retry().is_some()
                );
                let wait = retry_wait(&error, plan.worker.enrollment_retry_interval.get());
                let remaining = plan
                    .worker
                    .enrollment_deadline
                    .get()
                    .saturating_sub(clock.monotonic().saturating_duration_since(started));
                if !retryable || wait > remaining || remaining.is_zero() {
                    return Err(error);
                }
                tracing::warn!(error = %gang_types::error_chain(&error), retry_after = ?wait, "worker enrollment refused for now; retrying");
                clock.sleep(wait).await;
            }
        }
    };
    tracing::info!(refresh_after = ?tls.refresh, "worker generation starting");
    Ok(tls)
}

/// Obtains the next generation's TLS material while the current worker keeps running: waits for
/// the refresh point, then retries failed attempts only while the wait fits before expiration.
async fn renew<D: WorkerDeployment>(
    plan: &PreparedPlan<D>,
    provisioner: &D::Provisioner,
    enroller: &D::Enroller,
    clock: &D::Clock,
    current: &Tls,
) -> Result<Tls, WorkerError> {
    clock.sleep(current.refresh).await;
    loop {
        match acquire::<D>(plan, provisioner, enroller, clock, current.generation + 1).await {
            Ok(tls) => return Ok(tls),
            Err(error) => {
                let wait = retry_wait(&error, plan.worker.enrollment_retry_interval.get());
                let remaining = current.not_after.saturating_duration_since(clock.wall());
                if wait > remaining || remaining.is_zero() {
                    return Err(error);
                }
                tracing::warn!(error = %gang_types::error_chain(&error), retry_after = ?wait, "worker certificate renewal failed; retrying");
                clock.sleep(wait).await;
            }
        }
    }
}

/// Runs `check` until it returns a value, sleeping `interval` on the clock between attempts.
async fn poll_until<T, F: Future<Output = Option<T>>>(
    clock: &impl Clock,
    interval: Duration,
    mut check: impl FnMut() -> F,
) -> T {
    loop {
        if let Some(value) = check().await {
            return value;
        }
        clock.sleep(interval).await;
    }
}

/// Completes when the provisioner's preemption notice leaves the worker its grace period.
///
/// A failed check is logged and retried like a check that found no notice.
async fn preemption<P: NodeLifecyclePort, C, A>(
    provisioner: &P,
    clock: &impl Clock,
    plan: &Plan<C, A>,
    evacuation: &tokio::sync::watch::Sender<Option<WorkerEvacuation>>,
) {
    let notice = poll_until(
        clock,
        plan.worker.lifecycle_poll_interval.get(),
        move || async move {
            match provisioner.preemption_notice().await {
                Ok(Some(notice)) => {
                    evacuation.send_replace(Some(WorkerEvacuation::SpotInterruption));
                    tracing::info!(
                        terminate_at = notice.terminate_at.as_unix_millis(),
                        "preemption notice received"
                    );
                    Some(notice)
                }
                Ok(None) => {
                    if evacuation.borrow().is_none() {
                        match provisioner.rebalance_recommended().await {
                            Ok(true) => {
                                evacuation.send_replace(Some(WorkerEvacuation::RebalanceRecommendation));
                                tracing::info!("worker rebalance recommended");
                            }
                            Ok(false) => {}
                            Err(error) => tracing::warn!(%error, "rebalance recommendation check failed"),
                        }
                    }
                    None
                }
                Err(error) => {
                    tracing::warn!(error = %gang_types::error_chain(&error), "preemption check failed");
                    None
                }
            }
        },
    )
    .await;
    let wait = notice
        .terminate_at
        .saturating_duration_since(clock.wall())
        .saturating_sub(plan.worker.preemption_margin);
    clock.sleep(wait).await;
}

/// Completes once the provisioner reports the node as not parked.
///
/// A parked node is logged once and re-checked every `interval`. A failed check is logged and
/// retried the same way: it never lets a parked node serve.
async fn wait_until_serving<P: NodeLifecyclePort>(
    provisioner: &P,
    clock: &impl Clock,
    interval: Duration,
) {
    let logged = &AtomicBool::new(false);
    poll_until(clock, interval, move || async move {
        match provisioner.parked().await {
            Ok(false) => Some(()),
            Ok(true) => {
                if !logged.swap(true, Ordering::Relaxed) {
                    tracing::info!("node is parked; waiting");
                }
                None
            }
            Err(error) => {
                tracing::warn!(error = %gang_types::error_chain(&error), "parked check failed");
                None
            }
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use gang_clock::TestClock;
    use gang_config::ExecutionConfig;
    use gang_spi::MeasuredUsage;
    use gang_testkit::{
        Behaviour, FakeProvisioner, FakeScheduler, MemoryActionStore, MemoryContentStore,
        RecordingLimits, SandboxConfig, SandboxKey, TestLimits, TestPlugins,
    };
    use gang_types::{Bytes, FleetName, InstanceId, Isa, WorkerLifetime};

    use super::*;
    use crate::credentials::{Credentials, EnrollError};
    use crate::transport::ServerCaError;

    struct SpyCache {
        access: StoreAccess,
        content: MemoryContentStore,
        content_calls: AtomicUsize,
        action_calls: AtomicUsize,
    }

    impl SpyCache {
        fn new(access: StoreAccess) -> Self {
            Self {
                access,
                content: MemoryContentStore::new(),
                content_calls: AtomicUsize::new(0),
                action_calls: AtomicUsize::new(0),
            }
        }
    }

    impl CacheStorePort for SpyCache {
        type Content = MemoryContentStore;
        type Actions = MemoryActionStore;
        type Uploads = gang_testkit::MemoryUploadSessionStore;

        fn upload_session_store(&self) -> Result<Self::Uploads, PortError> {
            Ok(Self::Uploads::default())
        }

        fn content_store(&self) -> Result<Self::Content, PortError> {
            self.content_calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.content.clone())
        }

        fn action_store(&self) -> Result<Self::Actions, PortError> {
            self.action_calls.fetch_add(1, Ordering::SeqCst);
            Ok(MemoryActionStore::new())
        }

        fn worker_access(&self) -> StoreAccess {
            self.access
        }

        async fn measured_usage(&self) -> Result<Option<MeasuredUsage>, PortError> {
            Ok(None)
        }
    }

    struct DummyEnroller {
        clock: Arc<TestClock>,
    }

    impl crate::credentials::Enroller for DummyEnroller {
        async fn enroll(&self, _proof: gang_types::Proof) -> Result<Credentials, EnrollError> {
            Ok(Credentials {
                certificate: gang_types::CertificatePem::try_new(
                    "-----BEGIN CERTIFICATE-----\nCERT\n-----END CERTIFICATE-----",
                )
                .expect("valid cert pem"),
                private_key: gang_types::PrivateKeyPem::try_new(
                    "-----BEGIN PRIVATE KEY-----\nKEY\n-----END PRIVATE KEY-----",
                )
                .expect("valid key pem"),
                ca_certificate: gang_types::CertificatePem::try_new(
                    "-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----",
                )
                .expect("valid ca pem"),
                not_after: self.clock.wall() + Duration::from_secs(100),
            })
        }
    }

    struct DummyServerCa;

    impl ServerCaSource for DummyServerCa {
        async fn server_ca(&self) -> Result<Option<gang_types::CertificatePem>, ServerCaError> {
            Ok(None)
        }
    }

    struct SpyDeployment;

    impl WorkerDeployment for SpyDeployment {
        type Provisioner = FakeProvisioner;
        type Cache = Arc<SpyCache>;
        type Capabilities = gang_testkit::ScriptedProbe;
        type Scheduler = FakeScheduler;
        type Limits = RecordingLimits;
        type Clock = Arc<TestClock>;
        type Enroller = DummyEnroller;
        type ServerCa = DummyServerCa;
    }

    fn test_settings(root: &std::path::Path) -> WorkerSettings<TestPlugins> {
        let fleets = gang_config::Fleets::try_new(vec![gang_config::FleetMember {
            policy: gang_testkit::fleet_policy("example-fleet").expect("valid fleet policy"),
            sandbox: SandboxKey::Noop,
            options: gang_testkit::Opaque::default(),
        }])
        .expect("valid fleets")
        .worker_fleets();
        let executable = root.join("gang");
        std::fs::write(&executable, b"").expect("executable");
        WorkerSettings {
            fleets,
            actions: Arc::new(gang_config::ActionsConfig::default()),
            worker: WorkerConfig::default(),
            sandbox: SandboxConfig {
                noop: Some(gang_testkit::Opaque::default()),
                boxed: None,
                bwrap: None,
            },
            execution: ExecutionConfig::default(),
            controller_endpoints: Box::default(),
            limits: Some(TestLimits { max_pids: 512 }),
            executable,
            search_path: std::ffi::OsString::new(),
        }
    }

    #[tokio::test]
    async fn via_controller_never_opens_cache_stores() {
        let dir = tempfile::tempdir().expect("tempdir");
        let volume = dir.path().join("scratch");
        std::fs::create_dir(&volume).expect("scratch");
        let cache = Arc::new(SpyCache::new(StoreAccess::ViaController));
        let scheduler = FakeScheduler::new().expect("fake scheduler");
        scheduler.set_worker_scheme("grpc").expect("grpc scheme");
        scheduler.set_behaviour(Behaviour::Finish);
        let provisioner = FakeProvisioner::new(
            gang_spi::InstanceIdentity {
                instance: InstanceId::try_new("i-via").expect("instance"),
                instance_type: gang_types::InstanceType::LOCAL,
                fleet: FleetName::try_new("example-fleet").expect("fleet"),
                isa: Isa::X86_64,
            },
            WorkerLifetime::LongLived,
            volume,
            Bytes::new(256 * 1024 * 1024 * 1024),
        );
        let parts = WorkerParts::<SpyDeployment> {
            provisioner,
            cache: Arc::clone(&cache),
            capabilities: gang_testkit::ScriptedProbe::default(),
            scheduler: scheduler.clone(),
            clock: Arc::new(TestClock::default()),
            transport: Transport::Plain,
        };
        let result = run(
            parts,
            test_settings(dir.path()),
            |_, _| Ok(RecordingLimits::new(&gang_testkit::CallLog::default())),
            |_, _| {
                Ok(SandboxInfo {
                    environment: "host:test".parse().expect("env"),
                    supports_tree_cache: false,
                    supports_lazy_inputs: false,
                })
            },
            std::future::pending(),
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(cache.content_calls.load(Ordering::SeqCst), 0);
        assert_eq!(cache.action_calls.load(Ordering::SeqCst), 0);
        let specs = scheduler.specs();
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].store_access, StoreAccess::ViaController);
    }

    #[tokio::test]
    async fn direct_content_store_shuts_down_once_after_renewal_generations() {
        let dir = tempfile::tempdir().expect("tempdir");
        let volume = dir.path().join("scratch");
        std::fs::create_dir(&volume).expect("scratch");
        let cache = Arc::new(SpyCache::new(StoreAccess::Direct));
        let scheduler = FakeScheduler::new().expect("fake scheduler");
        scheduler.set_behaviour(Behaviour::Pending);
        let clock = Arc::new(TestClock::default());
        let provisioner = FakeProvisioner::new(
            gang_spi::InstanceIdentity {
                instance: InstanceId::try_new("i-direct").expect("instance"),
                instance_type: gang_types::InstanceType::LOCAL,
                fleet: FleetName::try_new("example-fleet").expect("fleet"),
                isa: Isa::X86_64,
            },
            WorkerLifetime::LongLived,
            volume,
            Bytes::new(256 * 1024 * 1024 * 1024),
        );
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let parts = WorkerParts::<SpyDeployment> {
            provisioner,
            cache: Arc::clone(&cache),
            capabilities: gang_testkit::ScriptedProbe::default(),
            scheduler: scheduler.clone(),
            clock: Arc::clone(&clock),
            transport: Transport::Mutual(DummyEnroller {
                clock: Arc::clone(&clock),
            }),
        };
        let handle = tokio::spawn(run(
            parts,
            test_settings(dir.path()),
            |_, _| Ok(RecordingLimits::new(&gang_testkit::CallLog::default())),
            |_, _| {
                Ok(SandboxInfo {
                    environment: "host:test".parse().expect("env"),
                    supports_tree_cache: false,
                    supports_lazy_inputs: false,
                })
            },
            async move {
                let _ = shutdown_rx.await;
            },
        ));

        scheduler.worker_starts().reached(1).await;
        assert_eq!(cache.content.shutdown_calls(), 0);

        // Advance past the 75 s refresh point so Generation 1 drains and Generation 2 starts.
        for _ in 0..80 {
            clock.advance(Duration::from_secs(1));
            tokio::task::yield_now().await;
            if scheduler.worker_starts().get() >= 2 {
                break;
            }
        }
        assert_eq!(scheduler.worker_starts().get(), 2);
        assert_eq!(
            cache.content.shutdown_calls(),
            0,
            "direct content store must stay live across certificate renewal generations"
        );

        shutdown_tx.send(()).expect("worker is listening");
        let result = handle.await.expect("worker task does not panic");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(scheduler.worker_opens().get(), 1);
        assert_eq!(scheduler.worker_closes().get(), 1);
        assert_eq!(
            cache.content.shutdown_calls(),
            1,
            "direct content store must shut down once at process teardown"
        );
    }

    #[tokio::test]
    async fn direct_content_store_shuts_down_once_when_open_worker_fails() {
        let dir = tempfile::tempdir().expect("tempdir");
        let volume = dir.path().join("scratch");
        std::fs::create_dir(&volume).expect("scratch");
        let cache = Arc::new(SpyCache::new(StoreAccess::Direct));
        let scheduler = FakeScheduler::plain().expect("fake scheduler");
        scheduler.fail_open_worker(gang_spi::Rejection::CacheDirectoryLocked);
        let provisioner = FakeProvisioner::new(
            gang_spi::InstanceIdentity {
                instance: InstanceId::try_new("i-direct-err").expect("instance"),
                instance_type: gang_types::InstanceType::LOCAL,
                fleet: FleetName::try_new("example-fleet").expect("fleet"),
                isa: Isa::X86_64,
            },
            WorkerLifetime::LongLived,
            volume,
            Bytes::new(256 * 1024 * 1024 * 1024),
        );
        let parts = WorkerParts::<SpyDeployment> {
            provisioner,
            cache: Arc::clone(&cache),
            capabilities: gang_testkit::ScriptedProbe::default(),
            scheduler: scheduler.clone(),
            clock: Arc::new(TestClock::default()),
            transport: Transport::Plain,
        };
        let error = run(
            parts,
            test_settings(dir.path()),
            |_, _| Ok(RecordingLimits::new(&gang_testkit::CallLog::default())),
            |_, _| {
                Ok(SandboxInfo {
                    environment: "host:test".parse().expect("env"),
                    supports_tree_cache: false,
                    supports_lazy_inputs: false,
                })
            },
            std::future::pending(),
        )
        .await
        .expect_err("open_worker failure must surface");
        assert!(matches!(
            error,
            WorkerError::Scheduler(PortError::Rejected {
                reason: gang_spi::Rejection::CacheDirectoryLocked,
                ..
            })
        ));
        assert_eq!(scheduler.worker_starts().get(), 0);
        assert_eq!(
            cache.content.shutdown_calls(),
            1,
            "direct content store must shut down once even when open_worker fails"
        );
    }
}
