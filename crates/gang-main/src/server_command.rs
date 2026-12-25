//! `gang server`: composes the control loop, the certificate endpoint and the listeners from the
//! configured plugins, announces how clients reach it once ready, and runs until shutdown.

use std::net::SocketAddr;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use gang_clock::SystemClock;
use gang_config::{
    AuthenticationConfig, DashboardConfig, Http2Config, IdentityConfig, PluginSet, ServerConfig,
    ServerRole, Transport,
};
use gang_engine::{Engine, EngineConfig};
use gang_os::cgroup::MemoryLimitError;
use gang_server::{
    DeviceSettings, HandshakeSettings, Listeners, LoginSettings, Parts, Provider, Providers,
    PublicEndpoint, RequestLimits, RuntimeRole, Server, ServerSettings, TlsSettings,
    TransportSettings, watch_runtime_delay,
};
use gang_spi::{ControllerId, ControllerReady, LoginClient, PluginContext};
use gang_types::announcement::{Announcement, ListenerRole};
use gang_types::{Bytes, Isa, NonZeroDuration, ProviderName, Url};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use crate::config_file::LoadedConfig;
use crate::errors::{MainError, Result};
use crate::logging;
use crate::output::Output;
use crate::plugins::{
    Cache, ClientAuthentication, Database, IdentityProvider, Plugins, Provisioner, Signer,
    WorkerAuthentication,
};
use crate::user_timeout::UserTimeoutListener;

/// The configuration section of one identity provider plugin.
type ProviderConfig = <Plugins as PluginSet>::IdentityProvider;

/// The configuration section of the client authentication plugin.
type ClientAuthenticationConfig = <Plugins as PluginSet>::ClientAuthentication;

/// The configuration section of the worker authentication plugin.
type WorkerAuthenticationConfig = <Plugins as PluginSet>::WorkerAuthentication;

/// The composed server's adapter types, as `gang_server` names them.
struct GangDeployment;

impl gang_server::Stack for GangDeployment {
    type Signer = Signer;
    type Clock = SystemClock;
    type Repository = Database;
    type Identity = IdentityProvider;
    type Clients = ClientAuthentication;
    type Workers = WorkerAuthentication;
}

impl gang_server::Deployment for GangDeployment {
    type Plugins = Plugins;
    type Provisioner = Arc<Provisioner>;
    type Cache = Cache;
    type Scheduler = Engine;
    type Listener = UserTimeoutListener;
}

/// Generates an identifier unique to this controller process.
fn controller_id() -> Result<ControllerId> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(MainError::ControllerId)?;
    let controller = ControllerId::new(format!("{:032x}", u128::from_be_bytes(bytes)));
    tracing::info!(%controller, "starting controller");
    Ok(controller)
}

/// Runs `gang server` with the configuration at `config` until shutdown.
pub(crate) fn run(config: &Path, out: &Output) -> Result<ExitCode> {
    logging::init(out.stderr_ansi())?;
    let loaded = LoadedConfig::load(config)?;
    let metrics = loaded.config.metrics.clone();
    logging::with_metrics(logging::MetricsRole::Server, &metrics, || {
        let cpus = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        let timeout = loaded.config.server.stop_timeout.get();
        let (control, data) = build_runtimes(cpus, loaded.config.server.control_plane_threads)?;
        control.spawn(watch_runtime_delay(
            SystemClock::new(),
            RuntimeRole::Control,
        ));
        data.spawn(watch_runtime_delay(SystemClock::new(), RuntimeRole::Data));
        let result = control.block_on(serve(loaded, out, data.handle().clone()));
        data.shutdown_timeout(timeout);
        control.shutdown_timeout(timeout);
        result
    })
}

fn build_runtimes(
    cpus: usize,
    control_threads: Option<std::num::NonZeroUsize>,
) -> Result<(tokio::runtime::Runtime, tokio::runtime::Runtime)> {
    let control_threads =
        control_threads.map_or(if cpus >= 4 { 2 } else { 1 }, std::num::NonZeroUsize::get);
    let data_threads = cpus.saturating_sub(control_threads).max(1);
    let control = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(control_threads)
        .thread_name("gang-control")
        .enable_all()
        .build()
        .map_err(MainError::Runtime)?;
    let data = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(data_threads)
        .thread_name("gang-data")
        .enable_all()
        .build()
        .map_err(MainError::Runtime)?;
    Ok((control, data))
}

/// Builds the server from `loaded`, announces how it is reached once ready, and runs it until
/// shutdown.
async fn serve(
    loaded: LoadedConfig,
    out: &Output,
    data_plane: tokio::runtime::Handle,
) -> Result<ExitCode> {
    serve_within(loaded, out, data_plane, gang_os::cgroup::memory_limit).await
}

/// [`serve`], proving the declared memory budgets against the limit `memory_limit` reads.
async fn serve_within(
    loaded: LoadedConfig,
    out: &Output,
    data_plane: tokio::runtime::Handle,
    memory_limit: impl FnOnce() -> std::result::Result<Option<Bytes>, MemoryLimitError>,
) -> Result<ExitCode> {
    let shutdown = gang_os::shutdown_signal().map_err(MainError::Signals)?;
    let (stop, stopped) = oneshot::channel();
    let (prepared, preparation) = oneshot::channel();
    let work = Box::pin(serve_prepared(
        loaded,
        out,
        async move {
            let _ = stopped.await;
        },
        prepared,
        data_plane,
        memory_limit,
    ));
    stop_during_preparation(shutdown, preparation, stop, work)
        .await
        .map(|result| result.unwrap_or(ExitCode::SUCCESS))
}

async fn stop_during_preparation<T>(
    shutdown: impl Future<Output = ()>,
    mut prepared: oneshot::Receiver<()>,
    stop: oneshot::Sender<()>,
    work: impl Future<Output = Result<T>>,
) -> Result<Option<T>> {
    tokio::pin!(work);
    tokio::select! {
        biased;
        () = shutdown => {
            if prepared.try_recv().is_ok() {
                let _ = stop.send(());
                work.await.map(Some)
            } else {
                Ok(None)
            }
        }
        result = &mut work => result.map(Some),
    }
}

async fn serve_prepared(
    loaded: LoadedConfig,
    out: &Output,
    shutdown: impl Future<Output = ()> + Send + 'static,
    prepared: oneshot::Sender<()>,
    data_plane: tokio::runtime::Handle,
    memory_limit: impl FnOnce() -> std::result::Result<Option<Bytes>, MemoryLimitError>,
) -> Result<ExitCode> {
    gang_engine::prove_memory(
        &loaded.config.declared_memory(),
        loaded.config.server.unbudgeted_memory_reserve,
        memory_limit,
    )?;
    if loaded.config.server.role == ServerRole::CacheProxy {
        return serve_proxy(loaded, out, shutdown, prepared, data_plane).await;
    }
    let controller = controller_id()?;
    let LoadedConfig { path, config, .. } = loaded;
    let server = config.server;
    let context = PluginContext { config_path: &path };
    let login = dashboard_login(&config.dashboard).await?;

    let (health, health_address) = bind_health(config.health_listen, &server.http2).await?;

    let (listeners, public_address, worker_address) =
        bind_listeners(config.listen, config.worker_listen, &server.http2).await?;
    let endpoint =
        resolve_public_endpoint(config.endpoint, server.transport.kind(), public_address)?;
    let derived_worker_endpoint = server.transport.kind().worker_url(worker_address)?;
    let worker_endpoint = resolve_worker_endpoint(config.worker_endpoint, derived_worker_endpoint);

    let provisioner_name = config.provisioner.key();
    let fleet = Arc::new(Provisioner::build(config.provisioner, &context)?);
    let cache = crate::plugins::server_cache(
        config.cache,
        &context,
        tokio::runtime::Handle::current(),
        data_plane.clone(),
    )?;
    let signer = Signer::build(config.signer, &context)?;
    let engine = EngineConfig::for_controller(worker_endpoint, &server, &config.metrics)
        .with_public_endpoint(&endpoint);
    let scheduler = Engine::try_new(engine)
        .map_err(MainError::Scheduler)?
        .with_data_plane(data_plane.clone());
    let repository = crate::plugins::server_database(
        config.database.ok_or_else(|| {
            MainError::Scheduler(gang_spi::PortError::config("controller database missing"))
        })?,
        &context,
        tokio::runtime::Handle::current(),
    )?;
    let (clients, workers) = build_authentication(config.authentication, &context)?;
    let providers = identity_providers(config.identity, &context)?;
    let attempt_budget = config.worker.attempt_budget(config.actions.timeout);
    let clock = Arc::new(SystemClock::new());

    let settings = server_settings(
        SettingsSource {
            actions: Arc::new(config.actions),
            scaling: Arc::new(config.scaling),
            poll_interval: config.poll_interval,
            attempt_budget,
            client_action_timeout: config.client_action_timeout,
            default_isa: config.default_isa,
            endpoint: endpoint.clone(),
            transport: transport_settings(&server),
            dashboard: config.dashboard,
            builds: config.builds,
            login,
            provisioner: provisioner_name,
        },
        server,
    )?;

    let server = Box::pin(Server::<GangDeployment>::prepare(
        Parts {
            provisioner: Arc::clone(&fleet),
            fleets: config.fleets,
            cache,
            signer,
            scheduler,
            repository,
            providers,
            clock: Arc::clone(&clock),
            listeners,
            controller,
            clients,
            workers,
        },
        settings,
    ))
    .await?
    .with_health(health)
    .with_data_plane(data_plane);

    let notes = server_announcements(
        &server,
        endpoint,
        (public_address, Some(worker_address), health_address),
    );
    let _ = prepared.send(());
    Box::pin(run_announced(server, shutdown, out, &notes)).await?;

    Ok(ExitCode::SUCCESS)
}

async fn serve_proxy(
    loaded: LoadedConfig,
    out: &Output,
    shutdown: impl Future<Output = ()> + Send + 'static,
    prepared: oneshot::Sender<()>,
    data_plane: tokio::runtime::Handle,
) -> Result<ExitCode> {
    use gang_spi::CacheStorePort as _;
    let config = loaded.config;
    let context = PluginContext {
        config_path: &loaded.path,
    };
    let listener = bind(ListenerRole::Public, config.listen).await?;
    let address = listener.local_addr().map_err(MainError::LocalAddress)?;
    let listener = UserTimeoutListener::new(listener, config.server.http2.keepalive_timeout.get());
    let endpoint =
        resolve_public_endpoint(config.endpoint, config.server.transport.kind(), address)?;
    let (health, health_address) = bind_health(config.health_listen, &config.server.http2).await?;
    let cache = crate::plugins::server_cache(
        config.cache,
        &context,
        tokio::runtime::Handle::current(),
        data_plane.clone(),
    )?;
    let stores =
        gang_spi::ControllerStores {
            content: Arc::new(cache.content_store().map_err(|source| MainError::Plugin {
                domain: "cache",
                source,
            })?),
            actions: Arc::new(cache.action_store().map_err(|source| MainError::Plugin {
                domain: "cache",
                source,
            })?),
            uploads: Arc::new(cache.upload_session_store().map_err(|source| {
                MainError::Plugin {
                    domain: "cache",
                    source,
                }
            })?),
        };
    let engine_config = EngineConfig::for_server(&config.server, &config.metrics);
    let proxy = gang_server::CacheProxy::prepare(
        listener,
        endpoint.clone(),
        Signer::build(config.signer, &context)?,
        Arc::new(SystemClock::new()),
        ClientAuthentication::build(config.authentication.clients, &context)?,
        config.server,
        data_plane.clone(),
    )
    .await?
    .with_health(health);
    let api = proxy.api();
    let (ready, readiness) = ControllerReady::channel();
    let startup = proxy
        .ca_pin()
        .map_or_else(|| Announcement::Plaintext(endpoint), Announcement::CaPin);
    let notes = announcements(address, None, health_address, startup);
    let _ = prepared.send(());
    let work = proxy.run(
        move |listening| async move {
            let mut tasks = tokio::task::JoinSet::new();
            tasks.spawn_on(
                gang_engine::serve_cache(engine_config, stores, listening, api, ready),
                &data_plane,
            );
            tasks
                .join_next()
                .await
                .ok_or_else(|| gang_spi::PortError::unavailable("cache listener task disappeared"))?
                .map_err(gang_spi::PortError::backend)?
        },
        shutdown,
    );
    let announce = async {
        announce_when_ready(readiness, out, &notes).await?;
        std::future::pending::<Result<()>>().await
    };
    tokio::select! { result = work => result?, result = announce => result? }
    Ok(ExitCode::SUCCESS)
}

/// Resolves the public endpoint from configuration or the bound address.
fn resolve_public_endpoint(
    endpoint: Option<Url>,
    transport: gang_config::ServerTransport,
    address: SocketAddr,
) -> Result<Url> {
    match endpoint {
        Some(url) => Ok(url),
        None => Ok(transport.public_url(address)?),
    }
}

async fn bind_health(
    address: Option<SocketAddr>,
    http2: &Http2Config,
) -> Result<(Option<UserTimeoutListener>, Option<SocketAddr>)> {
    let Some(address) = address else {
        return Ok((None, None));
    };
    let listener = bind(ListenerRole::Health, address).await?;
    let bound = listener.local_addr().map_err(MainError::LocalAddress)?;
    Ok((
        Some(UserTimeoutListener::new(
            listener,
            http2.keepalive_timeout.get(),
        )),
        Some(bound),
    ))
}

fn server_announcements(
    server: &Server<GangDeployment>,
    endpoint: Url,
    (public_address, worker, health): (SocketAddr, Option<SocketAddr>, Option<SocketAddr>),
) -> Vec<Announcement> {
    let startup = match server.ca_pin() {
        Some(pin) => Announcement::CaPin(pin),
        None => Announcement::Plaintext(endpoint),
    };
    announcements(public_address, worker, health, startup)
}

/// Binds both listeners before the controller begins serving.
async fn bind_listeners(
    listen: SocketAddr,
    worker_listen: SocketAddr,
    http2: &Http2Config,
) -> Result<(Listeners<UserTimeoutListener>, SocketAddr, SocketAddr)> {
    let public = bind(ListenerRole::Public, listen).await?;
    let public_address = public.local_addr().map_err(MainError::LocalAddress)?;
    let worker = bind(ListenerRole::Worker, worker_listen).await?;
    let worker_address = worker.local_addr().map_err(MainError::LocalAddress)?;
    let listeners = Listeners {
        public: UserTimeoutListener::new(public, http2.keepalive_timeout.get()),
        worker: UserTimeoutListener::new(worker, http2.keepalive_timeout.get()),
    };
    Ok((listeners, public_address, worker_address))
}

/// Runs `server`, printing `announcements` once the controller is ready.
async fn run_announced(
    server: Server<GangDeployment>,
    shutdown: impl Future<Output = ()> + Send + 'static,
    out: &Output,
    announcements: &[Announcement],
) -> Result<()> {
    let (ready, readiness) = ControllerReady::channel();
    let announced = async {
        Box::pin(announce_when_ready(readiness, out, announcements)).await?;
        std::future::pending::<Result<()>>().await
    };
    tokio::select! {
        biased;
        result = announced => result,
        result = Box::pin(server.run(shutdown, ready)) => result.map_err(Into::into),
    }
}

/// The configured values that `serve` builds the server settings from, besides the `[server]`
/// section.
struct SettingsSource {
    /// Shared action scheduling and resource policy.
    actions: Arc<gang_config::ActionsConfig>,
    /// Shared rate-based scaling policy.
    scaling: Arc<gang_config::ScalingConfig>,
    /// How often the control loop runs a pass.
    poll_interval: NonZeroDuration,
    /// How long a client action may take before it is timed out.
    client_action_timeout: NonZeroDuration,
    /// Budget computed from the configured worker, not adapter defaults.
    attempt_budget: std::time::Duration,
    /// The interface standard the server's default isa is.
    default_isa: Isa,
    /// The endpoint clients reach the public listener at.
    endpoint: Url,
    /// How accepted connections are handled.
    transport: TransportSettings,
    /// The operator dashboard's configuration.
    dashboard: DashboardConfig,
    /// The live builds configuration.
    builds: gang_config::BuildsConfig,
    /// The browser sign-in of the dashboard, with its client secret already loaded.
    login: Option<LoginSettings>,
    /// The key of the configured provisioner section.
    provisioner: &'static str,
}

/// Builds the server settings from the configured values and the `[server]` section.
fn server_settings(source: SettingsSource, server: ServerConfig) -> Result<ServerSettings> {
    Ok(ServerSettings {
        actions: source.actions,
        scaling: source.scaling,
        proxy_protocol: server.proxy_protocol.map(Arc::new),
        poll_interval: source.poll_interval,
        client_action_timeout: source.client_action_timeout,
        default_isa: source.default_isa,
        endpoint: PublicEndpoint::try_new(source.endpoint)?,
        transport: source.transport,
        roles: server.roles,
        limits: RequestLimits {
            max_request_size: usize::try_from(server.max_request_size.get()).unwrap_or(usize::MAX),
            request_timeout: server.request_timeout,
        },
        rate_limit: server.rate_limit,
        principal_seen_interval: server.principal_seen_interval,
        leadership: server.leadership,
        worker_lifecycle: server.worker_lifecycle,
        attempt_budget: source.attempt_budget,
        stop_timeout: server.stop_timeout,
        revocation_refresh_interval: server.revocation_refresh_interval,
        max_tracked_principals: server.max_tracked_principals,
        accept_error_backoff: server.accept_error_backoff,
        health_max_connections: server.health_max_connections,
        health_max_header_size: server.health_max_header_size.as_usize(),
        dashboard: source.dashboard,
        builds: source.builds,
        login: source.login,
        provisioner: source.provisioner.into(),
    })
}

/// Loads the client secret of `[dashboard.login]` once and builds the dashboard's browser sign-in
/// from it. `None` when the dashboard has no login.
async fn dashboard_login(dashboard: &DashboardConfig) -> Result<Option<LoginSettings>> {
    let Some(login) = &dashboard.login else {
        return Ok(None);
    };
    let source = login.client_secret.clone();
    let secret = tokio::task::spawn_blocking(move || source.load())
        .await
        .map_err(MainError::DashboardSecretTask)?
        .map_err(MainError::DashboardSecret)?;
    Ok(Some(LoginSettings {
        provider: login.provider.clone(),
        client: LoginClient {
            id: login.client_id.clone(),
            secret,
        },
        ttl: dashboard.login_ttl,
        session_max_age: dashboard.session_max_age,
        renewal_reuse: dashboard.renewal_reuse,
        device: dashboard.device.enabled.then_some(DeviceSettings {
            ttl: dashboard.device.ttl,
            poll_interval: dashboard.device.poll_interval,
        }),
    }))
}

/// Builds the listener and startup announcements that mean the server is ready.
fn announcements(
    public: SocketAddr,
    worker: Option<SocketAddr>,
    health: Option<SocketAddr>,
    startup: Announcement,
) -> Vec<Announcement> {
    let mut announcements = vec![Announcement::Listening(ListenerRole::Public, public)];
    if let Some(address) = worker {
        announcements.push(Announcement::Listening(ListenerRole::Worker, address));
    }
    if let Some(address) = health {
        announcements.push(Announcement::Listening(ListenerRole::Health, address));
    }
    announcements.push(startup);
    announcements
}

/// Prints the announcements once the server is ready. If the controller never became ready,
/// prints nothing because `run` reports why.
async fn announce_when_ready(
    readiness: oneshot::Receiver<()>,
    out: &Output,
    announcements: &[Announcement],
) -> Result<()> {
    if readiness.await.is_ok() {
        for announcement in announcements {
            out.data(announcement.to_string())?;
        }
    }
    Ok(())
}

/// Fills an omitted worker endpoint with the address derived from the bound listener.
fn resolve_worker_endpoint(configured: Option<Url>, derived: Url) -> Url {
    configured.unwrap_or(derived)
}

/// Builds the client and worker authentication plugins.
fn build_authentication(
    authentication: AuthenticationConfig<ClientAuthenticationConfig, WorkerAuthenticationConfig>,
    context: &PluginContext<'_>,
) -> Result<(ClientAuthentication, WorkerAuthentication)> {
    let clients = ClientAuthentication::build(authentication.clients, context)?;
    let workers = WorkerAuthentication::build(authentication.workers, context)?;
    Ok((clients, workers))
}

/// Builds the transport the `[server]` section selects.
fn transport_settings(server: &ServerConfig) -> TransportSettings {
    match &server.transport {
        Transport::Plaintext => TransportSettings::Plaintext,
        Transport::Tls { trust_domain } => TransportSettings::Tls(TlsSettings {
            trust_domain: trust_domain.clone(),
            certificate_backdate: server.certificate_backdate,
            certificate_ttl: server.certificate_ttl,
            reissue_at_percent: server.reissue_at_percent,
            handshake: HandshakeSettings {
                handshake_timeout: server.handshake_timeout,
                max_pending_handshakes: server.max_pending_handshakes,
                refusal_linger: server.refusal_linger,
            },
            endpoint_trust: server.endpoint_trust,
            ca_pinned: server.ca_pin.is_some(),
        }),
    }
}

/// Builds every configured identity provider: its verifier from its plugin section, and the
/// section clients see when the provider has an interactive login.
fn identity_providers(
    identity: IdentityConfig<ProviderConfig>,
    context: &PluginContext<'_>,
) -> Result<Providers<IdentityProvider>> {
    identity
        .providers
        .into_iter()
        .map(|(name, plugin)| provider(name, plugin, context))
        .collect()
}

/// Builds one identity provider from its plugin section.
fn provider(
    name: ProviderName,
    plugin: ProviderConfig,
    context: &PluginContext<'_>,
) -> Result<(ProviderName, Provider<IdentityProvider>)> {
    let section = serde_json::to_value(&plugin).map_err(|source| MainError::ProviderSection {
        provider: name.clone(),
        source,
    })?;
    let verifier = IdentityProvider::build(plugin, context)?;
    Ok((name, Provider::new(verifier, section)))
}

/// Binds the listening socket of `role` at `address`.
async fn bind(role: ListenerRole, address: SocketAddr) -> Result<TcpListener> {
    TcpListener::bind(address)
        .await
        .map_err(|source| MainError::Bind {
            role,
            address,
            source,
        })
}

#[cfg(test)]
mod tests {
    use gang_config::ServerTransport;
    use gang_engine::MemoryProofError;
    use gang_testkit::TestResult;

    use super::*;

    /// A refusal returns at once; this bounds a regression that starts serving instead.
    const TEST_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

    #[test]
    fn saturated_data_runtime_does_not_block_control_tasks() -> TestResult {
        use std::time::Duration;
        let (control, data) = build_runtimes(2, None)?;
        assert_eq!(control.metrics().num_workers(), 1);
        assert_eq!(data.metrics().num_workers(), 1);
        let (entered, entry) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let blocking = data.spawn(async move {
            entered.send(()).expect("entry observer");
            released
                .recv_timeout(Duration::from_secs(5))
                .expect("release data thread");
        });
        entry.recv_timeout(Duration::from_secs(5))?;
        let (observed, observation) = std::sync::mpsc::sync_channel(1);
        control.spawn(async move {
            let _ = observed.send(std::thread::current().name().map(str::to_owned));
        });
        let result = observation.recv_timeout(Duration::from_millis(250));
        release.send(())?;
        data.block_on(blocking)?;
        assert_eq!(
            result?.ok_or("missing thread name")?.as_str(),
            "gang-control"
        );
        control.shutdown_timeout(Duration::from_secs(1));
        data.shutdown_timeout(Duration::from_secs(1));
        Ok(())
    }

    #[test]
    fn transport_settings_preserve_ca_pin() -> TestResult {
        for (config, expected) in [
            ("trust_domain = 'example.test'\n", false),
            ("trust_domain = 'example.test'\nca_pin = 'signer'\n", true),
        ] {
            let server: ServerConfig = toml::from_str(config)?;
            let TransportSettings::Tls(tls) = transport_settings(&server) else {
                panic!("test configuration uses TLS");
            };
            assert_eq!(tls.ca_pinned, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn signal_during_preparation_exits_successfully() {
        let (prepared, preparation) = oneshot::channel();
        let (stop, _stopped) = oneshot::channel();
        let result = stop_during_preparation(
            std::future::ready(()),
            preparation,
            stop,
            std::future::pending::<Result<ExitCode>>(),
        )
        .await;
        assert!(matches!(result, Ok(None)));
        drop(prepared);
    }

    /// A controller that fails before readiness produces no startup announcements.
    #[tokio::test]
    async fn nothing_is_announced_when_the_controller_never_becomes_ready() {
        let (out, stdout, _) = Output::captured();
        let (ready, readiness) = ControllerReady::channel();
        let announcements = announcements(
            bound(),
            Some(loopback()),
            Some(bound()),
            Announcement::CaPin(gang_types::CaPin::new([7; 32])),
        );
        assert_eq!(
            announcements,
            vec![
                Announcement::Listening(ListenerRole::Public, bound()),
                Announcement::Listening(ListenerRole::Worker, loopback()),
                Announcement::Listening(ListenerRole::Health, bound()),
                Announcement::CaPin(gang_types::CaPin::new([7; 32])),
            ]
        );
        drop(ready);

        announce_when_ready(readiness, &out, &announcements)
            .await
            .expect("a dropped readiness signal is not an output error");
        assert!(stdout.text().is_empty());
    }

    /// A ready controller prints each announcement exactly once and in order.
    #[tokio::test]
    async fn every_announcement_is_printed_once_the_controller_is_ready() {
        let (out, stdout, _) = Output::captured();
        let (ready, readiness) = ControllerReady::channel();
        let announcements = announcements(
            bound(),
            Some(loopback()),
            Some(bound()),
            Announcement::CaPin(gang_types::CaPin::new([7; 32])),
        );
        assert_eq!(
            announcements,
            vec![
                Announcement::Listening(ListenerRole::Public, bound()),
                Announcement::Listening(ListenerRole::Worker, loopback()),
                Announcement::Listening(ListenerRole::Health, bound()),
                Announcement::CaPin(gang_types::CaPin::new([7; 32])),
            ]
        );
        ready.signal();

        announce_when_ready(readiness, &out, &announcements)
            .await
            .expect("announcements are written");
        let printed: Vec<Announcement> = stdout
            .text()
            .lines()
            .map(|line| line.parse().expect("each line is an announcement"))
            .collect();
        assert_eq!(printed, announcements);
    }

    fn bound() -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], 41000))
    }

    fn loopback() -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], 9090))
    }

    fn workers_endpoint() -> Url {
        Url::parse("grpcs://workers.example.com:8443").expect("test endpoint is a valid url")
    }

    #[test]
    fn loopback_listen_derives_the_worker_endpoint_from_the_bound_address() {
        let expected = ServerTransport::Plaintext
            .worker_url(bound())
            .expect("the bound address forms a url");
        let url = resolve_worker_endpoint(None, expected.clone());
        assert_eq!(url, expected);
        assert_eq!(url.as_str(), "grpc://127.0.0.1:41000/");
    }

    #[test]
    fn configured_endpoint_is_returned_unchanged_for_a_non_loopback_listen() {
        let derived = ServerTransport::Plaintext
            .worker_url(bound())
            .expect("the bound address forms a url");
        let url = resolve_worker_endpoint(Some(workers_endpoint()), derived);
        assert_eq!(url, workers_endpoint());
    }

    #[test]
    fn controller_id_has_128_bits_in_lowercase_hex() -> TestResult {
        let id = controller_id()?.to_string();
        assert_eq!(id.len(), 32);
        assert!(
            id.bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        );
        Ok(())
    }

    #[test]
    fn server_settings_preserve_leadership() -> TestResult {
        let server: ServerConfig = toml::from_str(
            "transport = 'plaintext'\nrevocation_refresh_interval = '7s'\n[leadership]\nttl = '20s'\nrenew_interval = '1s'\nclock_skew = '1s'\n",
        )?;
        let leadership = server.leadership.clone();
        let refresh = server.revocation_refresh_interval;
        let actions = Arc::new(gang_config::ActionsConfig {
            kill_grace: NonZeroDuration::from_secs(7),
            ..gang_config::ActionsConfig::default()
        });
        let scaling = Arc::new(gang_config::ScalingConfig::default());
        let settings = server_settings(
            SettingsSource {
                actions: Arc::clone(&actions),
                scaling: Arc::clone(&scaling),
                poll_interval: NonZeroDuration::from_secs(1),
                client_action_timeout: NonZeroDuration::from_secs(1),
                attempt_budget: std::time::Duration::from_secs(47),
                default_isa: Isa::X86_64,
                endpoint: Url::parse("http://127.0.0.1:8080")?,
                transport: transport_settings(&server),
                dashboard: DashboardConfig::default(),
                builds: gang_config::BuildsConfig::default(),
                login: None,
                provisioner: "local",
            },
            server,
        )?;
        assert!(Arc::ptr_eq(&settings.actions, &actions));
        assert!(Arc::ptr_eq(&settings.scaling, &scaling));
        assert_eq!(settings.leadership, leadership);
        assert_eq!(settings.revocation_refresh_interval, refresh);
        assert_eq!(settings.attempt_budget, std::time::Duration::from_secs(47));
        Ok(())
    }

    /// Server start proves the declared memory budgets against the process's memory limit before it
    /// binds anything: a limit below the declared sum plus the reserve refuses to start, so deleting
    /// the proof from the start path fails this test.
    #[tokio::test]
    async fn server_start_refuses_a_memory_limit_below_the_declared_budgets() -> TestResult {
        let path = crate::checked_in_configs::checked_in_config("gang.local.plaintext.toml")?;
        let loaded = LoadedConfig::load(&path)?;
        let declared = loaded.config.declared_memory();
        let reserve = loaded.config.server.unbudgeted_memory_reserve;
        let required = declared.total().saturating_add(reserve.get());
        let (out, _, _) = Output::captured();
        let too_small = Bytes::new(required.get() - 1);
        let refused = tokio::time::timeout(
            TEST_DEADLINE,
            serve_within(loaded, &out, tokio::runtime::Handle::current(), || {
                Ok(Some(too_small))
            }),
        )
        .await?;
        assert!(
            matches!(
                refused,
                Err(MainError::MemoryBudget(MemoryProofError::Budget(_)))
            ),
            "{refused:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn server_start_refuses_a_memory_limit_that_cannot_be_read() -> TestResult {
        let path = crate::checked_in_configs::checked_in_config("gang.local.plaintext.toml")?;
        let loaded = LoadedConfig::load(&path)?;
        let (out, _, _) = Output::captured();
        let refused = tokio::time::timeout(
            TEST_DEADLINE,
            serve_within(loaded, &out, tokio::runtime::Handle::current(), || {
                Err(MemoryLimitError::Unavailable {
                    reason: "no cgroup v2 line in /proc/self/cgroup",
                })
            }),
        )
        .await?;
        assert!(
            matches!(
                refused,
                Err(MainError::MemoryBudget(MemoryProofError::Limit(_)))
            ),
            "{refused:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn public_and_worker_listeners_report_os_chosen_ports() -> TestResult {
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        let (_listeners, public_address, worker_address) =
            bind_listeners(address, address, &Http2Config::default()).await?;
        assert_ne!(public_address.port(), 0);
        assert_ne!(worker_address.port(), 0);
        assert_ne!(public_address, worker_address);
        Ok(())
    }

    /// Every listener the controller serves, public, worker and health, hands out connections that
    /// carry the configured `keepalive_timeout` as their kernel user timeout.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn every_listener_applies_the_configured_keepalive_timeout() -> TestResult {
        use gang_config::KeepaliveTimeout;
        use gang_tls::Listener as _;
        use tokio::net::TcpStream;

        let http2 = Http2Config {
            keepalive_timeout: KeepaliveTimeout::from_units(7_000),
            ..Http2Config::default()
        };
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        let (mut listeners, public, worker) = bind_listeners(address, address, &http2).await?;
        let (health, health_address) = bind_health(Some(address), &http2).await?;
        let (mut health, health_address) = (
            health.ok_or("health listener")?,
            health_address.ok_or("health address")?,
        );
        let mut accepted = Vec::new();
        for (listener, bound) in [
            (&mut listeners.public, public),
            (&mut listeners.worker, worker),
            (&mut health, health_address),
        ] {
            let _client = TcpStream::connect(bound).await?;
            let (server, _) = listener.accept().await?;
            accepted.push(rustix::net::sockopt::tcp_user_timeout(&server)?);
        }
        assert_eq!(accepted, [7_000; 3]);
        Ok(())
    }
}
