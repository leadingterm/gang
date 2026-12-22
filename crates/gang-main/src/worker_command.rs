//! `gang worker`: composes one worker from the configured plugins and runs it until shutdown.

use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use gang_client::ClientOptions;
use gang_clock::{Clock, SystemClock};
use gang_config::{InputTrees, WorkerConfig, WorkerView};
use gang_engine::{Engine, EngineConfig};
use gang_spi::{ActionIsolationPort, HostProbe, PluginContext, SchedulerPort};
use gang_types::{AuthenticationSettings, ProviderName, Url};
use gang_worker::{SandboxInfo, Transport, WorkerDeployment, WorkerParts, WorkerSettings};

use crate::cli::WorkerArgs;
use crate::config_file::LoadedConfig;
use crate::enroller::WorkloadEnroller;
use crate::errors::{MainError, Result};
use crate::logging;
use crate::output::Output;
use crate::plugins::{Cache, Limits, Plugins, Provisioner, Sandbox, WorkerAuthenticationConfig};
use crate::runtime;
use crate::worker_server::{AdvertisedCa, ServerPin, WorkerServer};

/// The adapter types a `gang worker` runs on, as `gang_worker` names them.
struct GangWorker;

impl WorkerDeployment for GangWorker {
    type Provisioner = Provisioner;
    type Cache = Cache;
    type Capabilities = HostProbe;
    type Scheduler = Engine;
    type Limits = Limits;
    type Clock = SystemClock;
    type Enroller = WorkloadEnroller;
    type ServerCa = Option<AdvertisedCa>;
}

/// Runs `gang worker` with the configuration and endpoint flags in `args` until shutdown.
pub(crate) fn run(args: WorkerArgs, out: &Output) -> Result<ExitCode> {
    logging::init(out.stderr_ansi())?;
    let LoadedConfig { path, config } = LoadedConfig::load(&args.config)?;
    let mut view = config.into_worker_view();
    if view.execution.input_trees == InputTrees::Lazy {
        view.worker.runtime.worker_threads.get_or_insert_with(|| {
            std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN)
        });
    }
    let metrics = view.metrics.clone();
    with_worker_runtime(view.worker.runtime, &metrics, |dedicated_tasks| {
        serve(
            path,
            view,
            args.endpoint,
            args.worker_endpoint,
            dedicated_tasks,
        )
    })
}

fn with_worker_runtime<T, Run: Future<Output = Result<T>>>(
    runtime: gang_config::WorkerRuntimeConfig,
    metrics: &gang_config::MetricsConfig,
    worker: impl FnOnce(usize) -> Run,
) -> Result<T> {
    logging::with_metrics(logging::MetricsRole::Worker, metrics, || {
        runtime::block_on_worker(runtime, worker(logging::METRICS_READER_TASKS))
    })
}

/// Builds the worker from `view`, read from the configuration at `path`, and runs it until
/// shutdown, preemption, or a scheduler stop.
/// The endpoint flags override the configured `endpoint` and `worker_endpoint`.
async fn serve(
    path: PathBuf,
    view: WorkerView<Plugins>,
    endpoint_flag: Option<Url>,
    worker_endpoint_flag: Option<Url>,
    dedicated_tasks: usize,
) -> Result<ExitCode> {
    let shutdown = gang_os::shutdown_signal().map_err(MainError::Signals)?;
    let context = PluginContext { config_path: &path };
    let endpoint = effective_endpoint(endpoint_flag, view.endpoint);
    let public_endpoint = endpoint.clone();
    let access = server_access(&view.workers_authentication, endpoint)?;
    let pin = ServerPin::try_new(view.ca_pin, view.signer, &context)?;
    let worker_endpoint = effective_endpoint(worker_endpoint_flag, view.worker_endpoint);
    let provisioner = Provisioner::build(view.provisioner, &context)?;
    let cache = Cache::build(view.cache, &context)?;
    let scheduler = Engine::try_new(EngineConfig {
        worker_dedicated_tasks: dedicated_tasks,
        ..EngineConfig::for_worker(worker_endpoint, &view.worker)
    })
    .map_err(MainError::Scheduler)?;
    let controller_endpoints = public_endpoint
        .into_iter()
        .chain(std::iter::once(
            SchedulerPort::endpoints(&scheduler).worker.clone(),
        ))
        .collect();
    let transport = worker_transport(
        access,
        &SchedulerPort::endpoints(&scheduler).worker,
        pin,
        enrollment_options(&view.worker),
        Arc::new(SystemClock::new()),
    )?;

    let settings = WorkerSettings {
        actions: Arc::new(view.actions),
        fleets: view.fleets,
        worker: view.worker,
        sandbox: view.sandbox,
        execution: view.execution,
        controller_endpoints,
        limits: view.limits,
        executable: std::env::current_exe().map_err(MainError::CurrentExecutable)?,
        // Unset PATH resolves sandbox programs to nothing; the worker then fails to start.
        search_path: std::env::var_os("PATH").unwrap_or_default(),
    };
    let parts = WorkerParts::<GangWorker> {
        provisioner,
        cache,
        capabilities: HostProbe,
        scheduler,
        clock: SystemClock::new(),
        transport,
    };
    Box::pin(gang_worker::run::<GangWorker, Plugins>(
        parts,
        settings,
        |config, context| Limits::build(config, context).map_err(|error| error.source),
        |key, config| {
            let sandbox =
                Sandbox::build(key, config.clone(), &context).map_err(|error| error.source)?;
            Ok(SandboxInfo {
                environment: sandbox.environment().clone(),
                supports_tree_cache: sandbox.supports_tree_cache(),
                supports_lazy_inputs: sandbox.supports_lazy_inputs(),
            })
        },
        shutdown,
    ))
    .await?;
    Ok(ExitCode::SUCCESS)
}

/// The client settings of the worker's requests to the server: enrollment and the server-only CA fetch, from [worker].
#[must_use]
fn enrollment_options(worker: &WorkerConfig) -> ClientOptions {
    ClientOptions {
        http_timeout: worker.enrollment_request_timeout,
        max_response_size: worker.enrollment_max_response_size,
        ..ClientOptions::default()
    }
}

/// Where a worker reaches the server on its public endpoint, and whether it enrolls there.
enum ServerAccess {
    /// Mutual TLS: the worker enrolls through `provider` at `endpoint`.
    Enroll {
        provider: ProviderName,
        endpoint: Url,
    },
    /// No enrollment; the endpoint, when known, publishes the server CA.
    Anonymous(Option<Url>),
}

/// The worker's access to the server under `workers`.
///
/// # Errors
///
/// Returns [`MainError::WorkerEndpointMissing`] when worker authentication enrolls and no public
/// endpoint is known.
fn server_access(
    workers: &WorkerAuthenticationConfig,
    endpoint: Option<Url>,
) -> Result<ServerAccess> {
    match workers.enrollment_provider() {
        Some(provider) => Ok(ServerAccess::Enroll {
            provider: provider.clone(),
            endpoint: endpoint.ok_or(MainError::WorkerEndpointMissing)?,
        }),
        None => Ok(ServerAccess::Anonymous(endpoint)),
    }
}

/// Selects the worker transport: mutual TLS when worker authentication enrolls, server-only TLS
/// for a `grpcs` worker endpoint, plain gRPC otherwise. Performs no I/O: the server CA pin and
/// the server CA are resolved on first use, once the node serves.
///
/// # Errors
///
/// Returns [`MainError::WorkerEndpointMissing`] if a pinned server-only transport has no public
/// endpoint.
fn worker_transport(
    access: ServerAccess,
    worker_endpoint: &Url,
    pin: ServerPin,
    options: ClientOptions,
    clock: Arc<dyn Clock>,
) -> Result<Transport<WorkloadEnroller, Option<AdvertisedCa>>> {
    match access {
        ServerAccess::Enroll { provider, endpoint } => Ok(Transport::Mutual(
            WorkloadEnroller::new(WorkerServer::new(endpoint, pin, options, clock), provider),
        )),
        ServerAccess::Anonymous(_) if worker_endpoint.scheme() != "grpcs" => Ok(Transport::Plain),
        ServerAccess::Anonymous(None) if pin.is_pinned() => Err(MainError::WorkerEndpointMissing),
        ServerAccess::Anonymous(endpoint) => {
            Ok(Transport::ServerOnly(endpoint.map(|endpoint| {
                AdvertisedCa::new(WorkerServer::new(endpoint, pin, options, clock))
            })))
        }
    }
}

/// The public endpoint the worker enrolls with: the `--endpoint` flag when given, otherwise the
/// configured `endpoint`.
fn effective_endpoint(flag: Option<Url>, configured: Option<Url>) -> Option<Url> {
    flag.or(configured)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use gang_authn::{MtlsConfig, NoneConfig};
    use gang_clock::{TestClock, Timestamp};
    use gang_config::CaPinSetting;
    use gang_types::{CaPin, NonZeroBytes, NonZeroDuration, Url};

    use super::*;
    use crate::signer_pin::file_signer;

    #[cfg(target_os = "linux")]
    const TASK_CEILING_HELPER: gang_testkit::ChildTest =
        gang_testkit::ChildTest::new("worker_command::tests::worker_task_ceiling_child");

    #[cfg(target_os = "linux")]
    #[test]
    fn worker_runtime_with_metrics_stays_within_declared_tasks() -> gang_testkit::TestResult {
        let output = TASK_CEILING_HELPER.command()?.output()?;
        TASK_CEILING_HELPER.assert_completed(&output);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "child of worker_runtime_with_metrics_stays_within_declared_tasks"]
    fn worker_task_ceiling_child() -> gang_testkit::TestResult {
        use gang_cas::Compression;
        use vfs_store::ResidentAdmissionMetrics;

        fn thread_count() -> std::io::Result<usize> {
            std::fs::read_dir("/proc/self/task")?.try_fold(0, |count, task| task.map(|_| count + 1))
        }

        let baseline = thread_count()?;
        let scheduler = NonZeroUsize::new(2).unwrap();
        let blocking = NonZeroUsize::MIN;
        let runtime = gang_config::WorkerRuntimeConfig {
            worker_threads: Some(scheduler),
            max_blocking_threads: blocking,
        };
        let directory = tempfile::tempdir()?;
        let graveyard = NonZeroUsize::MIN;
        let mut spec = gang_engine::WorkerRuntimeSpec {
            actions: Arc::new(gang_config::ActionsConfig::default()),
            input_trees: InputTrees::Bind,
            worker: WorkerConfig {
                runtime,
                graveyard_workers: graveyard,
                ..WorkerConfig::default()
            },
            dedicated_tasks: 0,
            memory_pool: None,
            instance: gang_types::InstanceId::try_new("task-ceiling")?,
            instance_type: gang_types::InstanceType::LOCAL,
            properties: gang_types::FleetProperties::new(
                &gang_types::FleetName::try_new("task-ceiling")?,
                gang_types::Isa::X86_64,
                &"noop",
                &"host:test".parse()?,
                gang_types::Resources {
                    vcpus: 2,
                    memory: gang_types::Bytes::gib(4),
                    disk: gang_types::Bytes::gib(8),
                },
                &gang_types::FleetActionPolicy::default(),
                [],
            ),
            lifetime: gang_types::WorkerLifetime::LongLived,
            work_directory: directory.path().join("work"),
            retirement_marker: None,
            evacuation: None,
            fast_cas_directory: directory.path().join("cas"),
            fast_cas_budget: gang_types::Bytes::mib(16),
            admission_metrics: ResidentAdmissionMetrics::default(),
            trees_directory: None,
            entrypoint: std::env::current_exe()?,
            instance_name: String::new(),
            gang_version: env!("CARGO_PKG_VERSION").to_owned(),
            max_message_size: gang_engine::DEFAULT_WORKER_MAX_MESSAGE_SIZE,
            remote_compression: Compression::default(),
        };
        with_worker_runtime(
            runtime,
            &gang_config::MetricsConfig::default(),
            |dedicated_tasks| async move {
                spec.dedicated_tasks = dedicated_tasks;
                let without_exporter =
                    baseline + scheduler.get() + blocking.get() + graveyard.get();
                let declared = without_exporter + spec.dedicated_tasks;
                let stores = gang_spi::WorkerStores::<
                    gang_testkit::MemoryContentStore,
                    gang_testkit::MemoryActionStore,
                >::ViaController;
                let sample_and_stop = async move {
                    let steady = tokio::task::spawn_blocking(thread_count)
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(
                        steady <= declared,
                        "worker has {steady} live threads, declared at most {declared}"
                    );
                    assert!(steady > without_exporter, "the metrics reader was not live");
                };
                let clock = SystemClock::new();
                let worker = async {
                    let opened = gang_engine::Worker::open(spec, clock, None).await?;
                    let opened = opened
                        .run(stores, std::future::pending, sample_and_stop)
                        .await?;
                    opened.close().await;
                    Ok::<_, gang_engine::WorkerError>(())
                };
                Ok(
                    tokio::time::timeout(std::time::Duration::from_secs(5), worker)
                        .await
                        .expect("worker sampled its live threads and shut down"),
                )
            },
        )??;
        TASK_CEILING_HELPER.complete();
        Ok(())
    }

    fn endpoint() -> Url {
        Url::parse("https://127.0.0.1:8443").expect("test endpoint is a valid url")
    }

    fn clock() -> Arc<dyn Clock> {
        Arc::new(TestClock::new(Timestamp::UNIX_EPOCH))
    }

    #[test]
    fn enrollment_options_take_the_worker_section() {
        let worker = WorkerConfig {
            enrollment_request_timeout: NonZeroDuration::from_secs(23),
            enrollment_max_response_size: NonZeroBytes::mib(3),
            ..WorkerConfig::default()
        };
        let options = enrollment_options(&worker);
        assert_eq!(options.http_timeout, NonZeroDuration::from_secs(23));
        assert_eq!(options.max_response_size, NonZeroBytes::mib(3));
    }

    #[test]
    fn no_worker_authentication_over_grpc_is_plain() {
        let transport = worker_transport(
            server_access(
                &WorkerAuthenticationConfig::None(NoneConfig::default()),
                None,
            )
            .expect("anonymous access needs no endpoint"),
            &url("grpc://127.0.0.1:9090"),
            ServerPin::SystemRoots,
            ClientOptions::default(),
            clock(),
        )
        .expect("plain transport needs no network");
        assert!(matches!(transport, Transport::Plain));
    }

    #[test]
    fn no_worker_authentication_over_grpcs_uses_system_roots_without_public_endpoint() {
        let transport = worker_transport(
            server_access(
                &WorkerAuthenticationConfig::None(NoneConfig::default()),
                None,
            )
            .expect("anonymous access needs no endpoint"),
            &url("grpcs://127.0.0.1:9090"),
            ServerPin::SystemRoots,
            ClientOptions::default(),
            clock(),
        )
        .expect("server-only transport needs no public endpoint");
        assert!(matches!(transport, Transport::ServerOnly(None)));
    }

    #[test]
    fn a_pinned_server_only_transport_without_an_endpoint_is_rejected() {
        let result = worker_transport(
            server_access(
                &WorkerAuthenticationConfig::None(NoneConfig::default()),
                None,
            )
            .expect("anonymous access needs no endpoint"),
            &url("grpcs://127.0.0.1:9090"),
            ServerPin::Pinned(CaPin::new([0x42; 32])),
            ClientOptions::default(),
            clock(),
        );
        assert!(matches!(result, Err(MainError::WorkerEndpointMissing)));
    }

    #[test]
    fn mtls_worker_authentication_builds_mutual_transport() {
        let transport = worker_transport(
            server_access(&mtls(), Some(endpoint())).expect("endpoint is available"),
            &url("grpcs://127.0.0.1:9090"),
            ServerPin::SystemRoots,
            ClientOptions::default(),
            clock(),
        )
        .expect("the enroller is built without I/O");
        assert!(matches!(transport, Transport::Mutual(_)));
    }

    #[test]
    fn mtls_worker_authentication_without_an_endpoint_is_rejected() {
        let result = server_access(&mtls(), None);
        assert!(matches!(result, Err(MainError::WorkerEndpointMissing)));
    }

    #[test]
    fn selecting_a_signer_pinned_transport_reads_no_signer_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        let context = PluginContext {
            config_path: dir.path(),
        };
        for workers in [
            mtls(),
            WorkerAuthenticationConfig::None(NoneConfig::default()),
        ] {
            let pin = ServerPin::try_new(
                Some(CaPinSetting::Signer),
                file_signer(dir.path()),
                &context,
            )
            .expect("signer builds");
            let result = worker_transport(
                server_access(&workers, Some(endpoint())).expect("endpoint is available"),
                &url("grpcs://127.0.0.1:9090"),
                pin,
                ClientOptions::default(),
                clock(),
            );
            assert!(result.is_ok());
        }
        assert!(!dir.path().join("signer").exists());
    }

    #[test]
    fn selecting_a_server_only_transport_calls_no_server() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener binds");
        listener
            .set_nonblocking(true)
            .expect("listener is nonblocking");
        let endpoint = url(&format!(
            "https://{}",
            listener.local_addr().expect("listener address")
        ));
        let result = worker_transport(
            server_access(
                &WorkerAuthenticationConfig::None(NoneConfig::default()),
                Some(endpoint),
            )
            .expect("endpoint is available"),
            &url("grpcs://127.0.0.1:9090"),
            ServerPin::Pinned(CaPin::new([0x42; 32])),
            ClientOptions::default(),
            clock(),
        );
        assert!(matches!(result, Ok(Transport::ServerOnly(Some(_)))));
        assert_eq!(
            listener.accept().expect_err("no server connection").kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    fn flag_endpoint() -> Url {
        Url::parse("https://10.0.0.5:8443").expect("test endpoint is a valid url")
    }

    fn mtls() -> WorkerAuthenticationConfig {
        WorkerAuthenticationConfig::Mtls(MtlsConfig {
            provider: ProviderName::try_new("okta").expect("test provider is a valid name"),
            instance_identity: None,
            certificate_ttl: NonZeroDuration::from_hours(1),
            max_cached_certificates: NonZeroUsize::new(8).expect("8 is non-zero"),
        })
    }

    #[test]
    fn endpoint_flag_takes_precedence_over_the_configured_endpoint() {
        assert_eq!(
            effective_endpoint(Some(flag_endpoint()), Some(endpoint())),
            Some(flag_endpoint())
        );
    }

    #[test]
    fn configured_endpoint_is_used_without_a_flag() {
        assert_eq!(effective_endpoint(None, Some(endpoint())), Some(endpoint()));
    }

    #[test]
    fn endpoint_flag_enrolls_under_mtls_without_a_configured_endpoint() {
        let endpoint = effective_endpoint(Some(flag_endpoint()), None);
        let transport = worker_transport(
            server_access(&mtls(), endpoint).expect("endpoint is available"),
            &url("grpcs://127.0.0.1:9090"),
            ServerPin::SystemRoots,
            ClientOptions::default(),
            clock(),
        )
        .expect("the enroller is built without I/O");
        assert!(matches!(transport, Transport::Mutual(_)));
    }

    #[test]
    fn mtls_without_a_flag_or_configured_endpoint_is_rejected() {
        let endpoint = effective_endpoint(None, None);
        let result = server_access(&mtls(), endpoint);
        assert!(matches!(result, Err(MainError::WorkerEndpointMissing)));
    }

    fn url(text: &str) -> Url {
        Url::parse(text).expect("test endpoint is a valid url")
    }

    #[test]
    fn worker_endpoint_flag_replaces_the_configured_endpoint() {
        let configured = Some(url("grpcs://a.example.com:8443"));
        let result = effective_endpoint(Some(url("grpcs://b.example.com:8443")), configured);
        assert_eq!(result, Some(url("grpcs://b.example.com:8443")));
    }

    #[test]
    fn no_worker_endpoint_flag_keeps_the_configured_endpoint() {
        let result = effective_endpoint(None, Some(url("grpcs://a.example.com:8443")));
        assert_eq!(result, Some(url("grpcs://a.example.com:8443")));
    }

    #[test]
    fn no_worker_endpoint_flag_keeps_an_absent_endpoint_absent() {
        assert_eq!(effective_endpoint(None, None), None);
    }

    #[test]
    fn worker_endpoint_flag_fills_an_absent_endpoint() {
        let result = effective_endpoint(Some(url("grpcs://b.example.com:8443")), None);
        assert_eq!(result, Some(url("grpcs://b.example.com:8443")));
    }
}
