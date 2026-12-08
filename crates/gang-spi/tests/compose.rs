//! `compose!` over in-test plugins: typed configuration and dispatch to the selected plugin.

use std::convert::Infallible;
use std::error::Error;
use std::ffi::OsString;
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use gang_clock::Timestamp;
use gang_config::{ConfigError, GangConfig, SandboxSelection};
use gang_spi::{
    ActionExecutionOutcome, ActionExecutionSpec, ActionIsolationPort, ActionLimits,
    ActionLimitsPort, ActionMemoryPool, ActionScope, ActionStore, ActionUsage, Admitted,
    ApiRequestBody, ApiResponseBody, ApiService, Authenticated, AuthenticationPort, BlobStream,
    BuildError, ByteRange, CacheStorePort, CertificateSignerPort, ContentStore,
    ControllerConnections, ControllerEndpoints, ControllerReady, ControllerSpec, ControllerStores,
    EagerAttempt, ExpiringRecordPort, FleetInstance, FleetSupply, GateDecision, Listening,
    LoginPort, LoginRequest, LoginSupport, NetworkAccess, NodeLifecyclePort, Peer, Plugin,
    PluginContext, PortError, PreemptionNotice, ProofVerifierPort, ProvisionerPort, RecordId,
    RecordKey, RecordKind, RecordVersion, Rejection, RequestGate, RequestScope, SchedulerPort,
    SchedulerSnapshot, Scheme, ScratchVolumePort, SignatureAlgorithm, StateRepositoryPort,
    StoreAccess, StoreKind, Subject, WorkerSpec, WorkerStores, WorkerTls, WorkloadCredentialPort,
    Workspace, full_body,
};
use gang_testkit::must_ready as ready;
use gang_types::{
    AuthenticationSettings, Bytes, CertSerial, Digest, Fleet, FleetActionPolicy, FleetCatalog,
    FleetName, FleetProperties, Identity, InstanceId, InstanceLifecycle, Isa, MemorySettings,
    NetworkRequest, NonZeroBytes, Principal, Proof, ProviderName, RefreshToken, Resources, Url,
    WorkerLifetime,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

#[cfg(test)]
#[macro_use]
mod support;

use support::{
    Alpha, AuthOpen, AuthOpenConfig, AuthTls, AuthTlsConfig, Beta, Boxed, CacheCloud, CacheDisk,
    Direct, FakeFleetOptions, Memory, NumberConfig, OtherFleetOptions, SignerFile, SignerKms, Stub,
    Token, instance,
};

/// The fleet fixture: a name plus the provisioner's narrowed options, borrowed as a [`Fleet`].
struct TestFleet {
    name: FleetName,
    options: ProvisionerFleetOptions,
}

impl TestFleet {
    fn view(&self) -> Fleet<'_, ProvisionerFleetOptions> {
        Fleet {
            name: &self.name,
            isa: Isa::X86_64,
            instance: Resources {
                vcpus: 4,
                memory: Bytes::new(8 << 30),
                disk: Bytes::new(100 << 30),
            },
            options: &self.options,
        }
    }
}

fn test_fleet(options: ProvisionerFleetOptions) -> Result<TestFleet, Box<dyn Error>> {
    Ok(TestFleet {
        name: FleetName::try_new("workers")?,
        options,
    })
}

#[test]
fn observation_error_delegates_and_reports_mismatched_options() -> Result<(), Box<dyn Error>> {
    let text = CONFIG.replace(BETA_SECTION, ALPHA_SECTION);
    let provisioner = Provisioner::build(parse(&text)?.provisioner, &context())?;
    let fleet = test_fleet(ProvisionerFleetOptions::Alpha(FakeFleetOptions {
        capacity: "spot".to_owned(),
        machine_class: None,
    }))?;
    assert_eq!(
        provisioner.observation_error(fleet.view())?.as_deref(),
        Some("observation 1: spot")
    );
    let foreign = test_fleet(ProvisionerFleetOptions::Beta(OtherFleetOptions {}))?;
    assert!(matches!(
        provisioner.observation_error(foreign.view()),
        Err(PortError::Config(_))
    ));
    Ok(())
}

numbered_plugin!(Fake);

/// The scope the fake limits plugin hands out: the number it was built with and the launcher it
/// lends to the action.
#[derive(Debug)]
pub struct FakeScope {
    /// The plugin's number, reported back as the action's usage.
    number: u32,
    /// The launcher `launcher` lends; it names the number so the test can observe it.
    launcher: Box<[OsString]>,
}

impl ActionScope for FakeScope {
    fn launcher(&self) -> &[OsString] {
        &self.launcher
    }

    fn memory_cgroup(&self) -> Option<PathBuf> {
        None
    }
}

impl ActionLimitsPort for Fake {
    type Scope = FakeScope;

    async fn prepare(&self, _reserve: Bytes) -> Result<Option<ActionMemoryPool>, PortError> {
        Ok(None)
    }

    async fn enter(
        &self,
        _limits: &ActionLimits,
        _pool: Option<&Path>,
        _publish: impl FnOnce(&Path) -> std::io::Result<()> + Send,
    ) -> Result<FakeScope, PortError> {
        Ok(FakeScope {
            number: self.number,
            launcher: Box::new([
                OsString::from("fake-join"),
                OsString::from(self.number.to_string()),
            ]),
        })
    }

    async fn leave(&self, scope: FakeScope) -> Result<ActionUsage, PortError> {
        Ok(ActionUsage {
            peak_memory: Some(Bytes::new(u64::from(scope.number))),
            cpu_time: Duration::from_secs(u64::from(scope.number)),
            oom_kills: Some(0),
        })
    }

    async fn reap_worker(&self, _worker: u32, _pool: &Path) -> Result<(), PortError> {
        Ok(())
    }
}

gang_spi::compose! {
    provisioner: Provisioner { alpha: Alpha, beta: Beta },
    cache: Cache { disk: CacheDisk, cloud: CacheCloud },
    signer: Signer { kms: SignerKms, file: SignerFile },
    database: Database { memory: Memory },
    sandbox: Sandbox { direct: Direct, boxed: Boxed },
    identity_provider: IdentityProvider { token: Token },
    client_authentication: ClientAuthentication { token: AuthTls, none: AuthOpen },
    worker_authentication: WorkerAuthentication { mtls: AuthTls, none: AuthOpen },
    limits: Limits { fake: Fake },
}

const CONFIG: &str = r#"
poll_interval = "1s"
client_action_timeout = "1m"
default_isa = "x86-64"
listen = "127.0.0.1:9443"
worker_listen = "127.0.0.1:9090"
endpoint = "http://127.0.0.1:9443"

[server]
transport = "plaintext"


[authentication.clients.none]
number = 12

[authentication.workers.none]
number = 13

[[fleets]]
name = "workers"
isa = "x86-64"
sandbox = "boxed"
action_environment = "host:test"
min_instances = 0
max_instances = 4
vcpus_per_instance = 4
memory_per_instance = "8GiB"
disk_per_instance = "100GiB"
idle_timeout = "15s"
max_drain_wait = "1m"
boot_grace = "30s"

[provisioner.beta]
number = 2

[cache.disk]
number = 10

[signer.kms]
number = 11

[database.memory]
number = 4

[sandbox.direct]
number = 5
environment = "host:direct"

[sandbox.boxed]
number = 6
environment = "host:test"

[identity.providers.corp.token]
number = 7
"#;

// The beta section of `CONFIG`, and the alpha section that selects the other provisioner. Alpha
// requires `capacity`, which lives in the fleet's `[fleets.options]` table.
const BETA_SECTION: &str = "[provisioner.beta]\nnumber = 2";
const ALPHA_SECTION: &str =
    "[fleets.options]\ncapacity = \"spot\"\n\n[provisioner.alpha]\nnumber = 1";

fn parse(text: &str) -> Result<GangConfig<Plugins>, Box<dyn Error>> {
    Ok(text.parse()?)
}

fn sandbox_config(text: &str) -> Result<SandboxConfig, Box<dyn Error>> {
    Ok(parse(text)?.sandbox)
}

/// The programs the sandbox selection visits for `key`, in visit order.
fn visited_programs(sandbox: &mut SandboxConfig, key: SandboxKey) -> Vec<PathBuf> {
    let mut visited = Vec::new();
    sandbox
        .try_for_each_program(key, |program: &mut PathBuf| -> Result<(), Infallible> {
            visited.push(program.clone());
            Ok(())
        })
        .expect("the visitor never fails");
    visited
}

fn context() -> PluginContext<'static> {
    PluginContext {
        config_path: Path::new("gang.toml"),
    }
}

fn rejection(text: &str) -> Result<String, Box<dyn Error>> {
    match text.parse::<GangConfig<Plugins>>() {
        Ok(_) => Err("accepted".into()),
        Err(error) => Ok(gang_types::error_chain(&error).to_string()),
    }
}

fn execute(sandbox: &Sandbox) -> Result<ActionExecutionOutcome, Box<dyn Error>> {
    let argv = [OsString::from("true")];
    let spec = ActionExecutionSpec {
        command: gang_spi::ActionCommand::from_argv(&argv).ok_or("empty argv")?,
        launcher: &[],
        environment: &[],
        workspace: Workspace::Eager(EagerAttempt {
            root: Path::new("/work"),
        }),
        working_directory: Path::new("/work"),
        read_only_trees: &[],
        ephemeral_dirs: &[],
        network: NetworkAccess::Offline,
        memory_cgroup: None,
    };
    Ok(ready(async { sandbox.start(&spec).await?.wait().await })?)
}

#[test]
fn every_provisioner_port_reaches_the_selected_plugin() -> Result<(), Box<dyn Error>> {
    let config = parse(CONFIG)?;
    assert!(matches!(config.provisioner, ProvisionerConfig::Beta(_)));
    let provisioner = Provisioner::build(config.provisioner, &context())?;
    assert!(matches!(provisioner, Provisioner::Beta(_)));
    let fleet = test_fleet(ProvisionerFleetOptions::Beta(OtherFleetOptions {}))?;

    let mut supply = FleetSupply::default();
    ready(provisioner.supply(fleet.view(), &mut supply))?;
    assert_eq!(supply.desired, 2);
    assert_eq!(
        supply.instances,
        vec![FleetInstance {
            generation: gang_spi::InstanceGeneration::Unknown,
            id: instance(2)?,
            lifecycle: InstanceLifecycle::InService,
            launched_at: Timestamp::from_unix_millis(2),
            release_first: false,
        }]
    );
    ready(provisioner.supply(fleet.view(), &mut supply))?;
    assert_eq!(
        supply.instances.len(),
        1,
        "supply must overwrite its buffer"
    );

    ready(gang_testkit::fence::with_held(async |held| {
        provisioner
            .set_desired_capacity(held, fleet.view(), 4)
            .await
    }))?;
    ready(provisioner.supply(fleet.view(), &mut supply))?;
    assert_eq!(supply.desired, 4);
    ready(gang_testkit::fence::with_held(async |held| {
        provisioner
            .set_desired_capacity(held, fleet.view(), 2)
            .await
    }))?;
    ready(provisioner.supply(fleet.view(), &mut supply))?;
    assert_eq!(supply.desired, 2);
    ready(gang_testkit::fence::with_held(async |held| {
        provisioner
            .set_desired_capacity(held, fleet.view(), 0)
            .await
    }))?;
    ready(provisioner.supply(fleet.view(), &mut supply))?;
    assert_eq!(
        supply.desired, 1,
        "the existing instance must not be removed"
    );
    let gone = instance(1)?;
    assert!(matches!(
        ready(gang_testkit::fence::with_held(async |held| provisioner
            .terminate(held, fleet.view(), &gone, gang_spi::TerminationMode::ScaleIn)
            .await)),
        Err(gang_spi::RunError::Failed(PortError::NotFound(Subject::Instance(found)))) if found == gone
    ));
    assert_eq!(ready(provisioner.identity())?.instance, instance(2)?);
    assert_eq!(
        ready(provisioner.preemption_notice())?,
        Some(PreemptionNotice {
            terminate_at: Timestamp::from_unix_millis(2)
        })
    );
    assert_eq!(
        ready(provisioner.mount(&instance(2)?))?.capacity,
        Bytes::new(2)
    );
    assert_eq!(
        ready(provisioner.workload_credential())?.expose(),
        "workload-2"
    );
    Ok(())
}

#[test]
fn the_composed_provisioner_delegates_converge() -> Result<(), Box<dyn Error>> {
    let provisioner = Provisioner::build(parse(CONFIG)?.provisioner, &context())?;
    let fleet = test_fleet(ProvisionerFleetOptions::Beta(OtherFleetOptions {}))?;
    ready(gang_testkit::fence::with_held(async |held| {
        provisioner.converge(held, fleet.view()).await
    }))?;
    let Provisioner::Beta(beta) = &provisioner else {
        return Err("expected the beta provisioner".into());
    };
    assert_eq!(
        *beta.converges.lock(),
        1,
        "the composed provisioner did not delegate converge"
    );
    Ok(())
}

/// A provisioner that inherits the default convergence behaviour.
struct DefaultConverge;

impl ProvisionerPort for DefaultConverge {
    type FleetOptions = ProvisionerFleetOptions;

    async fn supply(
        &self,
        _fleet: Fleet<'_, Self::FleetOptions>,
        _into: &mut FleetSupply,
    ) -> Result<(), PortError> {
        Ok(())
    }

    async fn set_desired_capacity(
        &self,
        _held: &gang_spi::Held,
        _fleet: Fleet<'_, Self::FleetOptions>,
        _desired: u32,
    ) -> Result<gang_spi::CapacityChange, PortError> {
        Ok(gang_spi::CapacityChange { from: 0, to: 0 })
    }

    async fn terminate(
        &self,
        _held: &gang_spi::Held,
        _fleet: Fleet<'_, Self::FleetOptions>,
        _instance: &gang_types::InstanceId,
        _mode: gang_spi::TerminationMode,
    ) -> Result<(), PortError> {
        Ok(())
    }

    fn worker_lifetime(&self) -> WorkerLifetime {
        WorkerLifetime::LongLived
    }
}

#[test]
fn the_default_converge_refuses_an_expired_permission() -> Result<(), Box<dyn Error>> {
    let fleet = test_fleet(ProvisionerFleetOptions::Beta(OtherFleetOptions {}))?;
    assert!(DefaultConverge.observation_error(fleet.view())?.is_none());
    assert!(
        matches!(
            ready(gang_testkit::fence::with_expired_held(async |held| {
                DefaultConverge.converge(held, fleet.view()).await
            })),
            Err(gang_spi::RunError::Failed(PortError::Unavailable(_)))
        ),
        "the default converge accepted an expired permission"
    );
    Ok(())
}

#[test]
fn provisioner_reports_its_worker_lifetime_through_dispatch_for_both_plugins()
-> Result<(), Box<dyn Error>> {
    let beta = Provisioner::build(parse(CONFIG)?.provisioner, &context())?;
    assert_eq!(beta.worker_lifetime(), WorkerLifetime::SingleUse);

    let text = CONFIG.replace(BETA_SECTION, ALPHA_SECTION);
    let alpha = Provisioner::build(parse(&text)?.provisioner, &context())?;
    assert_eq!(alpha.worker_lifetime(), WorkerLifetime::LongLived);
    Ok(())
}

#[test]
fn selecting_the_other_provisioner_plugin_dispatches_to_it() -> Result<(), Box<dyn Error>> {
    let text = CONFIG.replace(BETA_SECTION, ALPHA_SECTION);
    let config = parse(&text)?;
    let provisioner = Provisioner::build(config.provisioner, &context())?;

    assert!(matches!(provisioner, Provisioner::Alpha(_)));
    let mut supply = FleetSupply::default();
    let fleet = test_fleet(ProvisionerFleetOptions::Alpha(FakeFleetOptions {
        capacity: "spot".to_owned(),
        machine_class: None,
    }))?;
    ready(provisioner.supply(fleet.view(), &mut supply))?;
    assert_eq!(supply.desired, 1);
    assert_eq!(
        ready(provisioner.workload_credential())?.expose(),
        "workload-1"
    );
    Ok(())
}

#[test]
fn composed_upload_stores_obey_the_session_contract() -> Result<(), Box<dyn Error>> {
    for text in [
        CONFIG.to_owned(),
        CONFIG.replace("[cache.disk]\nnumber = 10", "[cache.cloud]\nnumber = 20"),
    ] {
        let cache = Cache::build(parse(&text)?.cache, &context())?;
        let sessions: CacheUploads = cache.upload_session_store()?;
        ready(gang_testkit::upload_session_contract(&sessions))?;
    }
    Ok(())
}

#[test]
fn cache_port_reaches_the_selected_plugin_and_delegates_stores() -> Result<(), Box<dyn Error>> {
    let disk_config = parse(CONFIG)?;
    let disk_cache = Cache::build(disk_config.cache, &context())?;
    assert!(matches!(disk_cache, Cache::Disk(_)));
    assert_eq!(disk_cache.worker_access(), StoreAccess::ViaController);

    let cloud_text = CONFIG.replace("[cache.disk]\nnumber = 10", "[cache.cloud]\nnumber = 20");
    let cloud_config = parse(&cloud_text)?;
    let cloud_cache = Cache::build(cloud_config.cache, &context())?;
    assert!(matches!(cloud_cache, Cache::Cloud(_)));
    assert_eq!(cloud_cache.worker_access(), StoreAccess::Direct);

    let disk_content: CacheContent = disk_cache.content_store()?;
    let cloud_content: CacheContent = cloud_cache.content_store()?;
    assert!(matches!(&disk_content, CacheContent::Disk(store) if store.number() == 10));
    assert!(matches!(&cloud_content, CacheContent::Cloud(store) if store.number() == 20));
    assert_eq!(
        disk_content.usage().map(|u| (u.store, u.used)),
        Some((StoreKind::Content, 10))
    );
    assert_eq!(
        cloud_content.usage().map(|u| (u.store, u.used)),
        Some((StoreKind::Content, 20))
    );

    let disk_payload = bytes::Bytes::from_static(b"disk-blob");
    let disk_digest = Digest::from_bytes(&disk_payload);
    let cloud_payload = bytes::Bytes::from_static(b"cloud-blob");
    let cloud_digest = Digest::from_bytes(&cloud_payload);

    ready(disk_content.write(disk_digest, BlobStream::from_bytes(disk_payload.clone())))?;
    ready(cloud_content.write(cloud_digest, BlobStream::from_bytes(cloud_payload.clone())))?;

    let mut missing = Vec::new();
    ready(disk_content.find_missing(&[disk_digest, cloud_digest], &mut missing))?;
    assert_eq!(missing, vec![cloud_digest]);
    ready(cloud_content.find_missing(&[disk_digest, cloud_digest], &mut missing))?;
    assert_eq!(missing, vec![disk_digest]);

    let read_disk = ready(disk_content.read(disk_digest, ByteRange::FULL))?
        .ok_or("disk store should hold disk_digest")?;
    assert_eq!(ready(read_disk.collect())?, disk_payload);
    assert!(ready(disk_content.read(cloud_digest, ByteRange::FULL))?.is_none());

    let shared_cloud = Arc::new(cloud_content);
    let read_cloud = ready(shared_cloud.read(cloud_digest, ByteRange::FULL))?
        .ok_or("cloud store should hold cloud_digest")?;
    assert_eq!(ready(read_cloud.collect())?, cloud_payload);

    let env = gang_types::EnvironmentName::try_from("debian-13/2".to_owned())?;
    let disk_actions: CacheActions = disk_cache.action_store(&env)?;
    let cloud_actions: CacheActions = cloud_cache.action_store(&env)?;
    assert!(
        matches!(&disk_actions, CacheActions::Disk(store) if store.number() == 10 && store.environment() == "debian-13/2")
    );
    assert!(
        matches!(&cloud_actions, CacheActions::Cloud(store) if store.number() == 20 && store.environment() == "debian-13/2")
    );
    assert_eq!(
        disk_actions.usage().map(|u| (u.store, u.used)),
        Some((StoreKind::Action, 10))
    );
    assert_eq!(
        cloud_actions.usage().map(|u| (u.store, u.used)),
        Some((StoreKind::Action, 20))
    );

    let action_a = Digest::from_bytes(b"action-disk");
    let result_a = bytes::Bytes::from_static(b"result-disk");
    let action_b = Digest::from_bytes(b"action-cloud");
    let result_b = bytes::Bytes::from_static(b"result-cloud");

    ready(disk_actions.put(action_a, result_a.clone()))?;
    ready(cloud_actions.put(action_b, result_b.clone()))?;

    assert_eq!(ready(disk_actions.get(action_a))?, Some(result_a));
    assert_eq!(ready(disk_actions.get(action_b))?, None);
    let shared_cloud_actions = Arc::new(cloud_actions);
    assert_eq!(ready(shared_cloud_actions.get(action_b))?, Some(result_b));
    assert_eq!(ready(shared_cloud_actions.get(action_a))?, None);
    Ok(())
}

#[test]
fn composed_cache_declares_the_selected_plugins_memory() -> Result<(), Box<dyn Error>> {
    let budgeted = CONFIG.replace(
        "[cache.disk]\nnumber = 10",
        "[cache.disk]\nnumber = 10\nmemory = \"5MiB\"",
    );
    assert_eq!(parse(&budgeted)?.cache.declared_memory(), Bytes::mib(5));
    assert_eq!(parse(CONFIG)?.cache.declared_memory(), Bytes::new(0));
    Ok(())
}

#[test]
fn unknown_cache_plugin_is_rejected_with_the_accepted_keys() -> Result<(), Box<dyn Error>> {
    let message = rejection(&CONFIG.replace("[cache.disk]", "[cache.gcp]"))?;

    assert!(
        message.contains("gcp") && message.contains("disk") && message.contains("cloud"),
        "{message}"
    );
    Ok(())
}

#[test]
fn signer_port_reaches_the_selected_plugin() -> Result<(), Box<dyn Error>> {
    let config = parse(CONFIG)?;
    let signer = Signer::build(config.signer, &context())?;

    assert!(matches!(signer, Signer::Kms(_)));
    assert_eq!(signer.algorithm(), SignatureAlgorithm::EcdsaP256Sha256);
    assert_eq!(ready(signer.public_key())?, 11_u32.to_le_bytes());
    assert_eq!(
        ready(signer.sign(b"body"))?,
        [&11_u32.to_le_bytes()[..], b"body"].concat()
    );
    Ok(())
}

#[test]
fn unknown_signer_plugin_is_rejected_with_the_accepted_keys() -> Result<(), Box<dyn Error>> {
    let message = rejection(&CONFIG.replace("[signer.kms]", "[signer.gcp]"))?;

    assert!(
        message.contains("gcp") && message.contains("kms") && message.contains("file"),
        "{message}"
    );
    Ok(())
}

#[test]
fn scheduler_ports_reach_their_plugin() -> Result<(), Box<dyn Error>> {
    let scheduler = Stub::build(
        NumberConfig {
            number: 3,
            memory: Bytes::new(0),
        },
        &context(),
    )?;

    assert_eq!(
        scheduler.endpoints(),
        ControllerEndpoints {
            worker: Url::parse("grpc://worker-3.example:9090")?,
        }
    );

    let mut snapshot = SchedulerSnapshot::default();
    ready(scheduler.snapshot(&mut snapshot))?;
    assert_eq!(snapshot.queued[0].priority, 3);
    ready(scheduler.snapshot(&mut snapshot))?;
    assert_eq!(
        snapshot.queued.len(),
        1,
        "snapshot must overwrite its buffer"
    );

    let fleet = FleetName::try_new("example")?;
    let instance = InstanceId::try_new("node-1")?;
    assert!(matches!(
        ready(scheduler.set_draining(&fleet, &instance, true)),
        Err(PortError::Unavailable(_))
    ));
    assert!(matches!(
        ready(scheduler.retain_drains(
            gang_clock::Tick::ORIGIN,
            Duration::from_secs(30),
            &[(&fleet, &gang_spi::FleetSupply::default())],
        )),
        Err(PortError::Unavailable(_))
    ));

    Ok(())
}

/// A request gate that admits every request.
#[derive(Clone)]
struct TestGate;

impl RequestGate for TestGate {
    async fn admit(
        &self,
        _scope: RequestScope,
        _peer: &Peer,
        _parts: &mut http::request::Parts,
    ) -> Result<GateDecision, PortError> {
        Ok(GateDecision::Admit(Admitted::Authenticated(
            Authenticated {
                identity: Arc::new(Identity::new(
                    ProviderName::try_new("test").map_err(PortError::unavailable)?,
                    Principal::try_new("tester").map_err(PortError::unavailable)?,
                )),
                valid_until: None,
            },
        )))
    }
}

/// An API that answers every request with 200 and an empty body.
#[derive(Clone)]
struct TestApi;

impl ApiService for TestApi {
    async fn call(
        &self,
        _request: http::Request<ApiRequestBody>,
    ) -> http::Response<ApiResponseBody> {
        http::Response::new(full_body(bytes::Bytes::new()))
    }
}

#[test]
fn scheduler_runs_controller_and_worker() -> Result<(), Box<dyn Error>> {
    let scheduler = Stub::build(
        NumberConfig {
            number: 3,
            memory: Bytes::new(0),
        },
        &context(),
    )?;
    let cache = Cache::build(parse(CONFIG)?.cache, &context())?;
    let controller_stores = ControllerStores {
        uploads: Arc::new(cache.upload_session_store()?),
        content: Arc::new(cache.content_store()?),
        actions: Arc::new(cache.action_store(&gang_types::EnvironmentName::default())?),
    };

    let name = FleetName::try_new("workers")?;
    let properties = FleetProperties::new(
        &name,
        Isa::X86_64,
        &"boxed",
        &"host:test".parse()?,
        Resources {
            vcpus: 4,
            memory: Bytes::new(1),
            disk: Bytes::new(100 << 30),
        },
        &FleetActionPolicy::default(),
        [],
    );
    let catalog = FleetCatalog::try_new(vec![properties.clone()])?;
    let (observations, _receiver) = gang_spi::ObservationSink::channel(
        std::num::NonZeroUsize::MIN,
        std::num::NonZeroUsize::MIN,
    );
    let controller = ControllerSpec {
        actions: Arc::new(gang_config::ActionsConfig::default()),
        scaling: Arc::new(gang_config::ScalingConfig::default()),
        control_acquire_timeout: gang_types::NonZeroDuration::from_secs(1),
        retirement_fence: None,
        worker_admission: None,
        clock: Arc::new(gang_clock::TestClock::new(
            gang_clock::Timestamp::UNIX_EPOCH,
        )),
        fleets: &catalog,
        max_workers: 8,
        dispatch_limits: &[],
        client_action_timeout: Duration::from_mins(1),
        attempt_budget: gang_config::WorkerConfig::default()
            .attempt_budget(gang_config::ActionsConfig::default().timeout),
        observations: &observations,
    };
    let connections = ControllerConnections {
        public: Listening {
            connections: futures::stream::empty().boxed(),
            gate: TestGate,
        },
        worker: Listening {
            connections: futures::stream::empty().boxed(),
            gate: TestGate,
        },
        api: TestApi,
    };
    let (ready_signal, mut readiness) = ControllerReady::channel();
    ready(scheduler.run_controller(&controller, connections, controller_stores, ready_signal))?;
    assert!(
        readiness.try_recv().is_ok(),
        "the scheduler passes the readiness signal to its plugin"
    );

    let worker_instance = instance(3)?;
    let worker_spec = WorkerSpec {
        actions: Arc::new(gang_config::ActionsConfig::default()),
        memory_pool: None,
        instance: worker_instance,
        instance_type: gang_types::InstanceType::LOCAL,
        properties,
        lifetime: WorkerLifetime::LongLived,
        work_directory: PathBuf::from("/work"),
        fast_cas_directory: PathBuf::from("/work/cas"),
        fast_cas_budget: Bytes::new(1024),
        input_trees: gang_config::InputTrees::Bind,
        trees_directory: None,
        entrypoint: PathBuf::from("/usr/bin/gang"),
        retirement_marker: None,
        evacuation: None,
    };
    let worker_stores = WorkerStores::<CacheContent, CacheActions>::ViaController;
    let worker = ready(scheduler.open_worker(&worker_spec, None))?;
    let worker = ready(gang_spi::SchedulerWorker::run(
        worker,
        worker_stores,
        WorkerTls::Plain,
        std::future::ready(()),
    ))?;
    ready(gang_spi::SchedulerWorker::close(worker));
    Ok(())
}

#[test]
fn database_ports_reach_their_plugin() -> Result<(), Box<dyn Error>> {
    let config = parse(CONFIG)?;
    let plugin_context = context();
    let database = Database::build(config.database.ok_or("missing database")?, &plugin_context)?;

    let serial = CertSerial::try_new("ff")?;
    assert!(matches!(
        ready(database.revoke(&serial, Timestamp::UNIX_EPOCH)),
        Err(PortError::NotFound(Subject::Certificate(found))) if found == serial
    ));
    assert_eq!(ready(database.certificate(&serial))?, None);
    let revoked = ready(database.revoked())?;
    let [record] = revoked.as_slice() else {
        return Err("expected exactly one revoked record".into());
    };
    assert_eq!(record.identity.principal, Principal::try_new("db-4")?);
    Ok(())
}

#[test]
fn composed_database_forwards_expiring_record_pages() -> Result<(), Box<dyn Error>> {
    let config = parse(CONFIG)?;
    let database = Database::build(config.database.ok_or("missing database")?, &context())?;
    let kind = RecordKind::InfrastructureEvent;
    let first = RecordId::new([1; 32]);
    let second = RecordId::new([2; 32]);
    let now = Timestamp::from_unix_millis(1);
    let expires = Timestamp::from_unix_millis(10);
    for id in [first, second] {
        let key = RecordKey { kind, id };
        ready(database.insert(&[(key, b"event")], RecordVersion::new(1), now, expires))?;
    }
    let limit = NonZeroUsize::new(1).ok_or("nonzero limit")?;
    let mut page = Vec::new();
    assert!(ready(database.records(kind, None, limit, now, &mut page))?);
    assert_eq!(page[0].0, first);
    assert!(!ready(database.records(
        kind,
        Some(first),
        limit,
        now,
        &mut page
    ))?);
    assert_eq!(page[0].0, second);
    assert!(!ready(
        database.records(kind, None, limit, expires, &mut page)
    )?);
    assert!(page.is_empty());
    Ok(())
}

#[test]
fn identity_ports_reach_their_plugin() -> Result<(), Box<dyn Error>> {
    let config = parse(CONFIG)?;
    let plugin_context = context();
    let provider = config
        .identity
        .providers
        .into_values()
        .next()
        .ok_or("corp provider")?;
    let identity = IdentityProvider::build(provider, &plugin_context)?;

    assert_eq!(
        ready(identity.verify(&Proof::new("tok")))?.as_str(),
        "tok:7"
    );
    assert!(matches!(
        ready(identity.verify(&Proof::new("forged"))),
        Err(PortError::Rejected {
            reason: Rejection::InvalidProof,
            ..
        })
    ));
    let redirect_uri = Url::parse("http://127.0.0.1:1/callback")?;
    let challenge = ready(identity.begin_login(&LoginRequest {
        redirect_uri: &redirect_uri,
        client: None,
        offline: false,
    }))?;
    assert_eq!(
        challenge.authorization_url,
        Url::parse("http://127.0.0.1:1/callback?n=7&state=7")?
    );
    let callback_url = Url::parse("http://127.0.0.1:1/callback?code=c")?;
    let grant = ready(identity.complete_login(challenge.session, &callback_url))?;
    assert_eq!(grant.proof.expose(), "7");
    assert!(matches!(
        ready(identity.renew(&RefreshToken::new("r"), None)),
        Err(PortError::Unsupported { operation: "renew" })
    ));
    assert_eq!(identity.login(), LoginSupport::Interactive);
    Ok(())
}

#[test]
fn sandbox_builds_the_selected_plugin_and_dispatches_by_variant() -> Result<(), Box<dyn Error>> {
    let direct = Sandbox::build(SandboxKey::Direct, sandbox_config(CONFIG)?, &context())?;
    let boxed = Sandbox::build(SandboxKey::Boxed, sandbox_config(CONFIG)?, &context())?;

    assert!(matches!(direct, Sandbox::Direct(_)));
    assert!(matches!(boxed, Sandbox::Boxed(_)));
    assert_eq!(direct.environment().as_str(), "host:direct");
    assert_eq!(boxed.environment().as_str(), "host:test");
    assert!(!direct.supports_tree_cache());
    assert!(boxed.supports_tree_cache());
    assert!(!direct.supports_lazy_inputs());
    assert!(boxed.supports_lazy_inputs());
    assert_eq!(execute(&direct)?, ActionExecutionOutcome::Exited(5));
    assert_eq!(execute(&boxed)?, ActionExecutionOutcome::Exited(6));
    Ok(())
}

#[test]
fn a_sandbox_whose_section_is_absent_is_not_built() -> Result<(), Box<dyn Error>> {
    let text = CONFIG.replace(
        "[sandbox.direct]\nnumber = 5\nenvironment = \"host:direct\"\n",
        "",
    );

    let result = Sandbox::build(SandboxKey::Direct, sandbox_config(&text)?, &context());
    assert!(matches!(
        result,
        Err(BuildError {
            domain: "sandbox",
            source: PortError::Config(cause),
        }) if cause.to_string() == "sandbox `direct` has no [sandbox.direct] section"
    ));
    let boxed = Sandbox::build(SandboxKey::Boxed, sandbox_config(&text)?, &context())?;
    assert_eq!(execute(&boxed)?, ActionExecutionOutcome::Exited(6));
    Ok(())
}

#[test]
fn fleet_sandbox_is_parsed_as_a_typed_key() -> Result<(), Box<dyn Error>> {
    let config = parse(CONFIG)?;
    let fleet = config.fleets.get(0).ok_or("fleet entry")?;

    assert_eq!(fleet.sandbox, SandboxKey::Boxed);
    assert_eq!(SandboxKey::Boxed.to_string(), "boxed");
    Ok(())
}

#[test]
fn absent_limits_section_parses_to_no_limits() -> Result<(), Box<dyn Error>> {
    let config = parse(CONFIG)?;

    assert!(config.limits.is_none());
    Ok(())
}

#[test]
fn limits_port_reaches_the_selected_plugin() -> Result<(), Box<dyn Error>> {
    let config = parse(&format!("{CONFIG}\n[limits.fake]\nnumber = 8\n"))?;
    let limits = Limits::build(config.limits.ok_or("limits section")?, &context())?;
    assert!(matches!(limits, Limits::Fake(_)));

    ready(limits.prepare(Bytes::new(12345)))?;
    let requested = ActionLimits {
        cpu_count: NonZeroU32::new(2),
        memory: Some(NonZeroBytes::kib(1)),
        cpu_weight: None,
    };
    let scope = ready(limits.enter(&requested, None, |_| Ok(())))?;
    let expected = [OsString::from("fake-join"), OsString::from("8")];
    assert_eq!(scope.launcher(), expected.as_slice());
    assert_eq!(
        ready(limits.leave(scope))?,
        ActionUsage {
            peak_memory: Some(Bytes::new(8)),
            cpu_time: Duration::from_secs(8),
            oom_kills: Some(0),
        }
    );
    Ok(())
}

#[test]
fn unknown_limits_plugin_is_rejected_with_the_accepted_keys() -> Result<(), Box<dyn Error>> {
    let message = rejection(&format!("{CONFIG}\n[limits.gcp]\nnumber = 1\n"))?;

    assert!(
        message.contains("gcp") && message.contains("fake"),
        "{message}"
    );
    Ok(())
}

#[test]
fn two_limits_plugin_sections_are_rejected() -> Result<(), Box<dyn Error>> {
    rejection(&format!(
        "{CONFIG}\n[limits.fake]\nnumber = 8\n\n[limits.gcp]\nnumber = 9\n"
    ))?;
    Ok(())
}

#[test]
fn unknown_provisioner_backend_is_rejected_with_the_accepted_keys() -> Result<(), Box<dyn Error>> {
    let message = rejection(&CONFIG.replace("[provisioner.beta]", "[provisioner.gcp]"))?;

    assert!(
        message.contains("gcp") && message.contains("alpha") && message.contains("beta"),
        "{message}"
    );
    Ok(())
}

#[test]
fn two_provisioner_backends_are_rejected() -> Result<(), Box<dyn Error>> {
    rejection(&format!("{CONFIG}\n[provisioner.alpha]\nnumber = 1\n"))?;
    Ok(())
}

#[test]
fn scheduler_plugin_configuration_is_rejected() -> Result<(), Box<dyn Error>> {
    let message = rejection(&format!("{CONFIG}\n[scheduler.stub]\nnumber = 3\n"))?;
    assert!(message.contains("scheduler"), "{message}");
    Ok(())
}

#[test]
fn unknown_sandbox_and_unknown_plugin_fields_are_rejected() -> Result<(), Box<dyn Error>> {
    let default = rejection(&CONFIG.replace("sandbox = \"boxed\"", "sandbox = \"firejail\""))?;
    let section = rejection(&format!("{CONFIG}\n[sandbox.firejail]\nnumber = 1\n"))?;
    let field = rejection(&CONFIG.replace(
        "[signer.kms]\nnumber = 11",
        "[signer.kms]\nnumber = 11\ncolour = 1",
    ))?;

    assert!(
        default.contains("firejail") && default.contains("direct") && default.contains("boxed"),
        "{default}"
    );
    assert!(section.contains("firejail"), "{section}");
    assert!(field.contains("colour"), "{field}");
    Ok(())
}

#[test]
fn unknown_identity_plugin_is_rejected_with_the_accepted_keys() -> Result<(), Box<dyn Error>> {
    let message = rejection(&CONFIG.replace(
        "[identity.providers.corp.token]",
        "[identity.providers.corp.saml]",
    ))?;

    assert!(
        message.contains("saml") && message.contains("token"),
        "{message}"
    );
    Ok(())
}

#[test]
fn selected_configuration_serializes_and_reparses_to_the_same_plugin() -> Result<(), Box<dyn Error>>
{
    let config = parse(CONFIG)?;
    let provisioner = toml::to_string(&config.provisioner)?;
    let sandbox = toml::to_string(&config.sandbox)?;

    assert!(matches!(
        toml::from_str::<ProvisionerConfig>(&provisioner)?,
        ProvisionerConfig::Beta(inner) if inner.number == 2
    ));
    let reparsed = toml::from_str::<SandboxConfig>(&sandbox)?;
    assert!(reparsed.is_configured(SandboxKey::Boxed));
    let boxed = Sandbox::build(SandboxKey::Boxed, reparsed, &context())?;
    assert_eq!(execute(&boxed)?, ActionExecutionOutcome::Exited(6));
    Ok(())
}

#[test]
fn sandbox_programs_are_visited_for_the_selected_section_only() -> Result<(), Box<dyn Error>> {
    let mut sandbox = sandbox_config(&CONFIG.replace(
        "[sandbox.boxed]\nnumber = 6\n",
        "[sandbox.boxed]\nnumber = 6\nprogram = \"boxed-sandbox\"\n",
    ))?;
    assert_eq!(
        visited_programs(&mut sandbox, SandboxKey::Boxed),
        [PathBuf::from("boxed-sandbox")]
    );

    let mut absent = sandbox_config(
        &CONFIG
            .replace("sandbox = \"boxed\"", "sandbox = \"direct\"")
            .replace(
                "[sandbox.boxed]\nnumber = 6\nenvironment = \"host:test\"\n",
                "",
            ),
    )?;
    assert!(visited_programs(&mut absent, SandboxKey::Boxed).is_empty());
    Ok(())
}

#[test]
fn sandbox_program_visit_leaves_unselected_sections_untouched() -> Result<(), Box<dyn Error>> {
    let mut sandbox = sandbox_config(&CONFIG.replace(
        "[sandbox.boxed]\nnumber = 6\n",
        "[sandbox.boxed]\nnumber = 6\nprogram = \"boxed-sandbox\"\n",
    ))?;
    let mut calls = 0;
    sandbox.try_for_each_program(
        SandboxKey::Direct,
        |program: &mut PathBuf| -> Result<(), Infallible> {
            calls += 1;
            *program = PathBuf::from("/usr/bin/rewritten");
            Ok(())
        },
    )?;
    assert_eq!(calls, 0);
    assert_eq!(
        visited_programs(&mut sandbox, SandboxKey::Boxed),
        [PathBuf::from("boxed-sandbox")]
    );
    Ok(())
}

#[test]
fn sandbox_program_visit_rewrites_paths_in_place() -> Result<(), Box<dyn Error>> {
    let mut sandbox = sandbox_config(&CONFIG.replace(
        "[sandbox.boxed]\nnumber = 6\n",
        "[sandbox.boxed]\nnumber = 6\nprogram = \"boxed-sandbox\"\n",
    ))?;
    sandbox.try_for_each_program(
        SandboxKey::Boxed,
        |program: &mut PathBuf| -> Result<(), Infallible> {
            *program = PathBuf::from("/usr/bin/boxed-sandbox");
            Ok(())
        },
    )?;
    assert_eq!(
        visited_programs(&mut sandbox, SandboxKey::Boxed),
        [PathBuf::from("/usr/bin/boxed-sandbox")]
    );
    Ok(())
}

#[test]
fn sandbox_program_visit_stops_at_the_first_error() -> Result<(), Box<dyn Error>> {
    let mut sandbox = sandbox_config(&CONFIG.replace(
        "[sandbox.boxed]\nnumber = 6\n",
        "[sandbox.boxed]\nnumber = 6\nprogram = \"boxed-sandbox\"\n",
    ))?;
    let mut calls = 0;
    let result = sandbox.try_for_each_program(SandboxKey::Boxed, |_program: &mut PathBuf| {
        calls += 1;
        Err::<(), _>("refused")
    });
    assert_eq!(result, Err("refused"));
    assert_eq!(calls, 1);
    Ok(())
}

#[test]
fn network_request_round_trips_through_text() -> Result<(), Box<dyn Error>> {
    assert_eq!(NetworkRequest::Requested.to_string(), "requested");
    assert_eq!(NetworkRequest::NotRequested.to_string(), "not-requested");
    assert_eq!(
        "requested".parse::<NetworkRequest>()?,
        NetworkRequest::Requested
    );
    assert_eq!(
        "not-requested".parse::<NetworkRequest>()?,
        NetworkRequest::NotRequested
    );
    assert!(matches!(
        "open".parse::<NetworkRequest>(),
        Err(error) if error.to_string().contains("requested")
    ));
    Ok(())
}

fn seen_values(seen: &Mutex<Vec<String>>) -> Vec<String> {
    seen.lock().clone()
}

#[test]
fn composed_provisioner_registers_each_fleet_with_typed_options() -> Result<(), Box<dyn Error>> {
    let text = CONFIG.replace(BETA_SECTION, ALPHA_SECTION);
    let provisioner = Provisioner::build(parse(&text)?.provisioner, &context())?;
    let Provisioner::Alpha(alpha) = &provisioner else {
        return Err("expected the alpha provisioner".into());
    };
    let first = test_fleet(ProvisionerFleetOptions::Alpha(FakeFleetOptions {
        capacity: "spot".to_owned(),
        machine_class: None,
    }))?;
    let second = test_fleet(ProvisionerFleetOptions::Alpha(FakeFleetOptions {
        capacity: "on-demand".to_owned(),
        machine_class: None,
    }))?;
    provisioner.configure_fleet(first.view())?;
    provisioner.configure_fleet(second.view())?;
    assert_eq!(seen_values(&alpha.seen), ["spot", "on-demand"]);
    provisioner.reset_configured_fleets();
    assert!(seen_values(&alpha.seen).is_empty());
    let foreign = test_fleet(ProvisionerFleetOptions::Beta(OtherFleetOptions {}))?;
    assert!(matches!(
        provisioner.configure_fleet(foreign.view()),
        Err(PortError::Config(_))
    ));
    assert!(seen_values(&alpha.seen).is_empty());
    Ok(())
}

#[test]
fn each_provisioner_port_reaches_the_selected_plugin_with_its_options() -> Result<(), Box<dyn Error>>
{
    let text = CONFIG.replace(BETA_SECTION, ALPHA_SECTION);
    let provisioner = Provisioner::build(parse(&text)?.provisioner, &context())?;
    let Provisioner::Alpha(alpha) = &provisioner else {
        return Err("expected the alpha provisioner".into());
    };
    let fleet = test_fleet(ProvisionerFleetOptions::Alpha(FakeFleetOptions {
        capacity: "spot".to_owned(),
        machine_class: Some("n2".to_owned()),
    }))?;

    let mut supply = FleetSupply::default();
    ready(provisioner.supply(fleet.view(), &mut supply))?;
    ready(gang_testkit::fence::with_held(async |held| {
        provisioner
            .set_desired_capacity(held, fleet.view(), 1)
            .await
    }))?;
    assert_eq!(seen_values(&alpha.seen), ["spot", "spot"]);

    let provisioner = Provisioner::build(parse(CONFIG)?.provisioner, &context())?;
    let Provisioner::Beta(beta) = &provisioner else {
        return Err("expected the beta provisioner".into());
    };
    let fleet = test_fleet(ProvisionerFleetOptions::Beta(OtherFleetOptions {}))?;
    let mut supply = FleetSupply::default();
    ready(provisioner.supply(fleet.view(), &mut supply))?;
    assert_eq!(seen_values(&beta.seen), [""]);
    Ok(())
}

#[test]
fn foreign_fleet_options_are_rejected_without_panicking() -> Result<(), Box<dyn Error>> {
    let provisioner = Provisioner::build(parse(CONFIG)?.provisioner, &context())?;
    assert!(matches!(provisioner, Provisioner::Beta(_)));
    let fleet = test_fleet(ProvisionerFleetOptions::Alpha(FakeFleetOptions {
        capacity: "spot".to_owned(),
        machine_class: None,
    }))?;

    let mut supply = FleetSupply::default();
    assert!(matches!(
        ready(provisioner.supply(fleet.view(), &mut supply)),
        Err(PortError::Config(_))
    ));
    assert!(matches!(
        ready(gang_testkit::fence::with_held(async |held| provisioner
            .set_desired_capacity(held, fleet.view(), 2)
            .await)),
        Err(gang_spi::RunError::Failed(PortError::Config(_)))
    ));
    let gone = instance(1)?;
    assert!(matches!(
        ready(gang_testkit::fence::with_held(async |held| provisioner
            .terminate(
                held,
                fleet.view(),
                &gone,
                gang_spi::TerminationMode::ScaleIn
            )
            .await)),
        Err(gang_spi::RunError::Failed(PortError::Config(_)))
    ));
    Ok(())
}

#[test]
fn provisioner_options_list_every_plugin_by_key() {
    let listing = Plugins::provisioner_options();
    let keys: Vec<&str> = listing.iter().map(|(key, _)| *key).collect();
    assert_eq!(keys, ["alpha", "beta"]);

    let alpha: Vec<(&str, bool)> = listing[0]
        .1
        .iter()
        .map(|spec| (spec.key, spec.required))
        .collect();
    assert_eq!(alpha, [("capacity", true), ("machine_class", false)]);
    assert!(listing[1].1.is_empty());
}

fn fleet_options_error(text: &str) -> Result<String, Box<dyn Error>> {
    let error = parse(text).err().ok_or("expected a configuration error")?;
    match error.downcast_ref::<ConfigError>() {
        Some(ConfigError::FleetOptions { fleet, source }) => Ok(format!("{fleet}: {source}")),
        _ => Err(format!("unexpected error: {error}").into()),
    }
}

#[test]
fn unknown_fleet_option_is_rejected_with_the_accepted_keys() -> Result<(), Box<dyn Error>> {
    let text = CONFIG.replace(
        BETA_SECTION,
        "[fleets.options]\ncapacity = \"spot\"\nbogus = 1\n\n[provisioner.alpha]\nnumber = 1",
    );
    let message = fleet_options_error(&text)?;
    assert!(
        message.contains("workers")
            && message.contains("bogus")
            && message.contains("capacity")
            && message.contains("machine_class"),
        "{message}"
    );
    Ok(())
}

#[test]
fn missing_required_fleet_option_is_rejected() -> Result<(), Box<dyn Error>> {
    let text = CONFIG.replace(
        BETA_SECTION,
        "[fleets.options]\nmachine_class = \"n2\"\n\n[provisioner.alpha]\nnumber = 1",
    );
    let message = fleet_options_error(&text)?;
    assert!(message.contains("capacity"), "{message}");
    Ok(())
}

#[test]
fn reserved_machine_class_needs_on_demand_capacity() -> Result<(), Box<dyn Error>> {
    let text = CONFIG.replace(
        BETA_SECTION,
        "[fleets.options]\ncapacity = \"spot\"\nmachine_class = \"reserved\"\n\n[provisioner.alpha]\nnumber = 1",
    );
    let message = fleet_options_error(&text)?;
    assert!(
        message.contains("workers")
            && message.contains("machine class reserved needs capacity on-demand"),
        "{message}"
    );
    Ok(())
}

#[test]
fn reserved_machine_class_with_on_demand_capacity_parses() -> Result<(), Box<dyn Error>> {
    let text = CONFIG.replace(
        BETA_SECTION,
        "[fleets.options]\ncapacity = \"on-demand\"\nmachine_class = \"reserved\"\n\n[provisioner.alpha]\nnumber = 1",
    );
    parse(&text)?;
    Ok(())
}

#[test]
fn valid_fleet_options_parse_into_the_fleet_properties() -> Result<(), Box<dyn Error>> {
    let config = parse(&CONFIG.replace(BETA_SECTION, ALPHA_SECTION))?;
    let properties = config.fleets.catalog().fleets();
    assert_eq!(properties[0].get("capacity"), Some("spot"));
    Ok(())
}

fn provider_names(settings: &impl AuthenticationSettings) -> Vec<&str> {
    settings
        .providers()
        .iter()
        .map(ProviderName::as_str)
        .collect()
}

#[test]
fn client_authentication_section_parses_the_selected_plugin() -> Result<(), Box<dyn Error>> {
    let config: ClientAuthenticationConfig = toml::from_str("[token]\nnumber = 1")?;
    assert!(config.requires_tls());
    assert_eq!(provider_names(&config), ["example-idp"]);

    let open: ClientAuthenticationConfig = toml::from_str("[none]\nnumber = 2")?;
    assert!(!open.requires_tls());
    assert!(provider_names(&open).is_empty());
    Ok(())
}

#[test]
fn client_authentication_rejects_two_sections() {
    let text = "[token]\nnumber = 1\n[none]\nnumber = 2";
    assert!(toml::from_str::<ClientAuthenticationConfig>(text).is_err());
}

#[test]
fn client_authentication_rejects_an_unknown_key_and_lists_the_accepted_ones() {
    let message = toml::from_str::<ClientAuthenticationConfig>("[bogus]\nnumber = 1")
        .expect_err("an unknown key is accepted")
        .to_string();
    assert!(
        message.contains("token") && message.contains("none"),
        "{message}"
    );
}

#[test]
fn worker_authentication_rejects_an_unknown_key_and_lists_the_accepted_ones() {
    let message = toml::from_str::<WorkerAuthenticationConfig>("[bogus]\nnumber = 1")
        .expect_err("an unknown key is accepted")
        .to_string();
    assert!(
        message.contains("mtls") && message.contains("none"),
        "{message}"
    );
}

#[test]
fn client_authentication_builds_the_selected_plugin_and_reports_its_scheme()
-> Result<(), Box<dyn Error>> {
    let token: ClientAuthenticationConfig = toml::from_str("[token]\nnumber = 1")?;
    let plugin = ClientAuthentication::build(token, &context())?;
    assert!(matches!(plugin.scheme(), Scheme::Mtls));

    let none: ClientAuthenticationConfig = toml::from_str("[none]\nnumber = 2")?;
    let plugin = ClientAuthentication::build(none, &context())?;
    assert!(matches!(plugin.scheme(), Scheme::None));
    Ok(())
}

#[test]
fn composed_types_report_their_domain_keys() {
    assert_eq!(Provisioner::DOMAIN, "provisioner");
    assert_eq!(Cache::DOMAIN, "cache");
    assert_eq!(Signer::DOMAIN, "signer");
    assert_eq!(Sandbox::DOMAIN, "sandbox");
    assert_eq!(ClientAuthentication::DOMAIN, "client_authentication");
    assert_eq!(WorkerAuthentication::DOMAIN, "worker_authentication");
}

#[test]
fn config_enums_report_the_key_of_the_selected_plugin() -> Result<(), Box<dyn Error>> {
    let config = parse(CONFIG)?;
    assert_eq!(config.provisioner.key(), "beta");
    assert_eq!(config.cache.key(), "disk");
    assert_eq!(config.signer.key(), "kms");

    let alpha = parse(&CONFIG.replace(BETA_SECTION, ALPHA_SECTION))?;
    assert_eq!(alpha.provisioner.key(), "alpha");
    Ok(())
}

#[test]
fn authentication_enums_delegate_to_the_selected_plugin_config() -> Result<(), Box<dyn Error>> {
    let tls: AuthTlsConfig = toml::from_str("number = 1")?;
    let client: ClientAuthenticationConfig = toml::from_str("[token]\nnumber = 1")?;
    assert_eq!(client.requires_tls(), tls.requires_tls());
    assert_eq!(provider_names(&client), provider_names(&tls));

    let open: AuthOpenConfig = toml::from_str("number = 2")?;
    let worker: WorkerAuthenticationConfig = toml::from_str("[none]\nnumber = 2")?;
    assert_eq!(worker.requires_tls(), open.requires_tls());
    assert_eq!(provider_names(&worker), provider_names(&open));
    Ok(())
}

#[test]
fn sandbox_keys_round_trip_through_names_and_serde() -> Result<(), Box<dyn Error>> {
    #[derive(Deserialize, Serialize)]
    struct Holder {
        sandbox: SandboxKey,
    }

    assert_eq!(SandboxKey::ALL, [SandboxKey::Direct, SandboxKey::Boxed]);
    assert_eq!(SandboxKey::NAMES, ["direct", "boxed"]);
    for key in SandboxKey::ALL {
        assert_eq!(key.as_str().parse::<SandboxKey>()?, key);
        assert_eq!(key.to_string(), key.as_str());
    }
    let error = "tcp"
        .parse::<SandboxKey>()
        .err()
        .ok_or("expected an unknown-name error")?;
    assert_eq!(error.input(), "tcp");
    assert_eq!(error.expected(), SandboxKey::NAMES);

    let text = toml::to_string(&Holder {
        sandbox: SandboxKey::Boxed,
    })?;
    assert_eq!(text, "sandbox = \"boxed\"\n");
    assert_eq!(toml::from_str::<Holder>(&text)?.sandbox, SandboxKey::Boxed);
    assert!(toml::from_str::<Holder>("sandbox = \"tcp\"").is_err());
    Ok(())
}
