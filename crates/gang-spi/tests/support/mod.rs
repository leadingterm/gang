//! Plugins shared by the `compose!` integration tests. Each test crate declares this module and
//! composes the same plugins, so every item here is used by both crates.

use gang_spi::UploadSessionStore;
use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::path::PathBuf;

use gang_clock::{Tick, Timestamp};
use gang_spi::{
    Acquisition, ActionExecutionOutcome, ActionExecutionSpec, ActionIsolationPort, ActionStore,
    ActionsView, ApiService, ApplyRecords, Authenticated, AuthenticationHost, AuthenticationPort,
    BlobStream, ByteRange, CacheStorePort, CandidateGeneration, CandidatePriority, Capabilities,
    CertStatus, CertificateIssue, CertificateSignerPort, CertificateTarget, ClientCertificates,
    ContentStore, ControllerConnections, ControllerDrain, ControllerEndpoints,
    ControllerHostIdentity, ControllerId, ControllerIdentityPort, ControllerReady, ControllerSpec,
    ControllerStores, CredentialLifecyclePort, EngineStore, Evidence, ExpiringRecordPort,
    FleetInstance, FleetOptions, FleetSupply, Held, Insert, InstanceIdentity, IssuedCertRecord,
    IssuedCertificate, IssuedToken, LeaderLeasePort, LearnedHistory, Lease, LeaseCandidate,
    LeaseEpoch, ListingLimits, LoginChallenge, LoginClient, LoginGrant, LoginPort, LoginRequest,
    LoginSupport, MeasuredUsage, MountedScratchVolume, NodeLifecyclePort, Plugin, PluginContext,
    PortError, PreemptionNotice, PrincipalRecord, ProofVerifierPort, ProvisionerPort, QueuedDemand,
    Record, RecordBatchSeq, RecordChange, RecordId, RecordKey, RecordKind, RecordVersion,
    RecordedScalingEvent, Rejection, Remove, Renewal, Replace, RequestGate, RevocationEpoch,
    SandboxPrograms, SandboxedAction, ScalingAuditEvent, ScalingEventSeq, SchedulerPort,
    SchedulerSnapshot, SchedulerWorker, Scheme, ScratchVolumePort, SignatureAlgorithm,
    StateRepositoryPort, StoreAccess, StoreKind, Subject, Takeover, TokenIssue, WorkerSpec,
    WorkerStores, WorkerTls, WorkloadCredentialPort, validate_record_changes,
};
use gang_types::{
    ActionResources, AuthenticationSettings, Bytes, CertSerial, Digest, Fleet, FleetName, FleetSet,
    Identity, InstanceId, InstanceLifecycle, Isa, LoginSession, MemorySettings, Principal, Proof,
    ProviderName, RefreshToken, Url, WorkerLifetime,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

/// Every in-test plugin is built from `number = N`; the number is what its ports report.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, gang_types::WorkerReads)]
#[worker_reads(controller = "a test plugin: no worker runs it")]
#[serde(deny_unknown_fields)]
pub struct NumberConfig {
    /// The number that the plugin's ports report.
    pub number: u32,
    /// The controller memory the plugin's configuration budgets; zero unless a test sets it.
    #[serde(default)]
    pub memory: Bytes,
}

impl MemorySettings for NumberConfig {
    fn declared_memory(&self) -> Bytes {
        self.memory
    }
}

impl SandboxPrograms for NumberConfig {
    fn supports_capability(&self, _: gang_types::Capability) -> bool {
        false
    }

    fn try_for_each_program<E>(
        &mut self,
        _visit: &mut impl FnMut(&mut PathBuf) -> Result<(), E>,
    ) -> Result<(), E> {
        Ok(())
    }

    fn try_for_each_root<E>(
        &mut self,
        _visit: &mut impl FnMut(&mut gang_types::AbsolutePathBuf) -> Result<(), E>,
    ) -> Result<(), E> {
        Ok(())
    }
}

/// Declares a plugin built from `number = N`. Test crates reuse it through `#[macro_use] mod support;`.
macro_rules! numbered_plugin {
    ($plugin:ident) => {
        /// A plugin built from `NumberConfig`, whose ports report its `number`.
        pub struct $plugin {
            number: u32,
        }

        impl Plugin for $plugin {
            type Config = NumberConfig;

            fn build(
                config: NumberConfig,
                _context: &PluginContext<'_>,
            ) -> Result<Self, PortError> {
                Ok(Self {
                    number: config.number,
                })
            }
        }
    };
}

/// The instance id that a plugin built from `number` reports.
pub fn instance(number: u32) -> Result<InstanceId, PortError> {
    InstanceId::try_new(format!("node-{number}")).map_err(PortError::backend)
}

/// Options of the `alpha` provisioner: a capacity class and an optional machine class.
#[derive(Debug, Deserialize, FleetOptions)]
#[serde(deny_unknown_fields)]
#[fleet_options(validate = FakeFleetOptions::check)]
pub struct FakeFleetOptions {
    /// Capacity class.
    pub capacity: String,
    /// Optional machine class.
    pub machine_class: Option<String>,
}

impl FakeFleetOptions {
    /// Rejects `machine_class = "reserved"` unless `capacity` is `"on-demand"`. The
    /// `FleetOptions` derive calls this from its `validate` hook when the configuration loads,
    /// so a violation fails the parse and names the fleet.
    ///
    /// # Errors
    ///
    /// Returns a lowercase message, without a trailing period, naming the violated rule.
    pub fn check(&self) -> Result<(), String> {
        if self.machine_class.as_deref() == Some("reserved") && self.capacity != "on-demand" {
            return Err("machine class reserved needs capacity on-demand".to_owned());
        }
        Ok(())
    }
}

/// Options of the `beta` provisioner: none.
#[derive(Debug, Deserialize, FleetOptions)]
#[serde(deny_unknown_fields)]
pub struct OtherFleetOptions {}

/// The value a provisioner's ports record for their fleet options, so tests can see which
/// options reached the plugin.
pub trait SeenOptions {
    /// The value recorded for these options.
    fn seen(&self) -> String;
}

impl SeenOptions for FakeFleetOptions {
    fn seen(&self) -> String {
        self.capacity.clone()
    }
}

impl SeenOptions for OtherFleetOptions {
    fn seen(&self) -> String {
        String::new()
    }
}

macro_rules! provisioner_plugin {
    ($plugin:ident, $lifetime:expr, $options:ty) => {
        /// A provisioner plugin whose ports record the fleet options they receive.
        pub struct $plugin {
            number: u32,
            desired: Mutex<u32>,
            /// The fleet options each port call received, in call order.
            pub seen: Mutex<Vec<String>>,
            /// Number of convergence calls received.
            pub converges: Mutex<usize>,
        }

        impl Plugin for $plugin {
            type Config = NumberConfig;

            fn build(
                config: NumberConfig,
                _context: &PluginContext<'_>,
            ) -> Result<Self, PortError> {
                Ok(Self {
                    number: config.number,
                    desired: Mutex::new(config.number),
                    seen: Mutex::new(Vec::new()),
                    converges: Mutex::new(0),
                })
            }
        }

        impl $plugin {
            fn record(&self, options: &$options) {
                self.seen.lock().push(options.seen());
            }
        }

        impl ProvisionerPort for $plugin {
            type FleetOptions = $options;

            fn reset_configured_fleets(&self) {
                self.seen.lock().clear();
            }

            fn configure_fleet(
                &self,
                fleet: Fleet<'_, Self::FleetOptions>,
            ) -> Result<(), PortError> {
                self.record(fleet.options);
                Ok(())
            }

            fn observation_error(
                &self,
                fleet: Fleet<'_, Self::FleetOptions>,
            ) -> Result<Option<String>, PortError> {
                Ok(Some(format!(
                    "observation {}: {}",
                    self.number,
                    fleet.options.seen()
                )))
            }

            async fn supply(
                &self,
                fleet: Fleet<'_, Self::FleetOptions>,
                into: &mut FleetSupply,
            ) -> Result<(), PortError> {
                self.record(fleet.options);
                into.desired = *self.desired.lock();
                into.requested = None;
                into.events.clear();
                into.instances.clear();
                into.exits.clear();
                into.warm = 0;
                into.abandoned = 0;
                into.launch_failure = None;
                into.instances.push(FleetInstance {
                    generation: gang_spi::InstanceGeneration::Unknown,
                    id: instance(self.number)?,
                    lifecycle: InstanceLifecycle::InService,
                    launched_at: Timestamp::from_unix_millis(u64::from(self.number)),
                    release_first: false,
                });
                Ok(())
            }

            async fn converge(
                &self,
                held: &Held,
                _fleet: Fleet<'_, Self::FleetOptions>,
            ) -> Result<(), PortError> {
                held.check()?;
                *self.converges.lock() += 1;
                Ok(())
            }

            async fn set_desired_capacity(
                &self,
                held: &Held,
                fleet: Fleet<'_, Self::FleetOptions>,
                desired: u32,
            ) -> Result<gang_spi::CapacityChange, PortError> {
                held.check()?;
                self.record(fleet.options);
                let mut current = self.desired.lock();
                held.check()?;
                let from = *current;
                *current = if desired < *current {
                    desired.max(1)
                } else {
                    desired
                };
                Ok(gang_spi::CapacityChange { from, to: *current })
            }

            async fn terminate(
                &self,
                held: &Held,
                fleet: Fleet<'_, Self::FleetOptions>,
                instance: &InstanceId,
                _mode: gang_spi::TerminationMode,
            ) -> Result<(), PortError> {
                held.check()?;
                self.record(fleet.options);
                Err(PortError::NotFound(Subject::Instance(instance.clone())))
            }

            fn worker_lifetime(&self) -> WorkerLifetime {
                $lifetime
            }
        }

        impl ControllerIdentityPort for $plugin {
            async fn incarnation(&self) -> Result<ControllerHostIdentity, PortError> {
                Ok(ControllerHostIdentity::Persistent(instance(self.number)?))
            }
        }

        impl NodeLifecyclePort for $plugin {
            async fn identity(&self) -> Result<InstanceIdentity, PortError> {
                Ok(InstanceIdentity {
                    instance: instance(self.number)?,
                    instance_type: gang_types::InstanceType::LOCAL,
                    fleet: FleetName::try_new("workers").map_err(PortError::backend)?,
                    isa: Isa::X86_64,
                })
            }

            async fn preemption_notice(&self) -> Result<Option<PreemptionNotice>, PortError> {
                let terminate_at = Timestamp::from_unix_millis(u64::from(self.number));
                Ok(Some(PreemptionNotice { terminate_at }))
            }

            async fn parked(&self) -> Result<bool, PortError> {
                Ok(false)
            }
        }

        impl ScratchVolumePort for $plugin {
            async fn mount(
                &self,
                _instance: &InstanceId,
            ) -> Result<MountedScratchVolume, PortError> {
                Ok(MountedScratchVolume {
                    path: "/scratch".into(),
                    capacity: Bytes::new(u64::from(self.number)),
                })
            }
        }

        impl WorkloadCredentialPort for $plugin {
            async fn workload_credential(&self) -> Result<Proof, PortError> {
                Ok(Proof::new(format!("workload-{}", self.number)))
            }
        }
    };
}

provisioner_plugin!(Alpha, WorkerLifetime::LongLived, FakeFleetOptions);
provisioner_plugin!(Beta, WorkerLifetime::SingleUse, OtherFleetOptions);

/// In-memory [`ContentStore`] tagged with its cache plugin's `number`.
#[derive(Debug)]
pub struct StubContentStore {
    number: u32,
    blobs: Mutex<BTreeMap<Digest, bytes::Bytes>>,
}

impl StubContentStore {
    /// Creates an empty tagged content store.
    #[must_use]
    pub fn new(number: u32) -> Self {
        Self {
            number,
            blobs: Mutex::new(BTreeMap::new()),
        }
    }

    /// The plugin number this store belongs to.
    #[must_use]
    pub const fn number(&self) -> u32 {
        self.number
    }
}

impl ContentStore for StubContentStore {
    async fn find_missing(
        &self,
        digests: &[Digest],
        missing: &mut Vec<Digest>,
    ) -> Result<(), PortError> {
        missing.clear();
        let blobs = self.blobs.lock();
        for &digest in digests {
            if !digest.is_empty() && !blobs.contains_key(&digest) {
                missing.push(digest);
            }
        }
        Ok(())
    }

    async fn read(
        &self,
        digest: Digest,
        _range: ByteRange,
    ) -> Result<Option<BlobStream>, PortError> {
        if digest.is_empty() {
            return Ok(Some(BlobStream::empty()));
        }
        Ok(self
            .blobs
            .lock()
            .get(&digest)
            .cloned()
            .map(BlobStream::from_bytes))
    }

    async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
        let bytes = body.collect().await?;
        if Digest::from_bytes(&bytes) != digest {
            return Err(PortError::refused(Rejection::DigestMismatch));
        }
        if !digest.is_empty() {
            self.blobs.lock().insert(digest, bytes);
        }
        Ok(())
    }

    fn usage(&self) -> Option<EngineStore> {
        Some(EngineStore {
            store: StoreKind::Content,
            used: u64::from(self.number),
            budget: 1024,
            evicted: 0,
        })
    }
}

/// In-memory [`ActionStore`] tagged with its cache plugin's `number` and environment.
#[derive(Debug)]
pub struct StubActionStore {
    number: u32,
    environment: String,
    entries: Mutex<BTreeMap<Digest, bytes::Bytes>>,
}

impl StubActionStore {
    /// Creates an empty tagged action store.
    #[must_use]
    pub fn new(number: u32, environment: &gang_types::EnvironmentName) -> Self {
        Self {
            number,
            environment: environment.as_str().to_owned(),
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    /// The plugin number this store belongs to.
    #[must_use]
    pub const fn number(&self) -> u32 {
        self.number
    }

    /// The environment this action store was opened for.
    #[must_use]
    pub fn environment(&self) -> &str {
        &self.environment
    }
}

impl ActionStore for StubActionStore {
    async fn open(&self, action: Digest) -> Result<Option<gang_spi::ActionRead>, PortError> {
        Ok(self
            .entries
            .lock()
            .get(&action)
            .cloned()
            .map(gang_spi::ActionRead::from_bytes))
    }

    async fn put(&self, action: Digest, result: bytes::Bytes) -> Result<(), PortError> {
        self.entries.lock().insert(action, result);
        Ok(())
    }

    fn usage(&self) -> Option<EngineStore> {
        Some(EngineStore {
            store: StoreKind::Action,
            used: u64::from(self.number),
            budget: 2048,
            evicted: 0,
        })
    }
}

macro_rules! cache_plugin {
    ($plugin:ident, $access:expr) => {
        numbered_plugin!($plugin);

        impl CacheStorePort for $plugin {
            type Content = StubContentStore;
            type Actions = StubActionStore;
            type Uploads = gang_testkit::MemoryUploadSessionStore;

            fn upload_session_store(&self) -> Result<Self::Uploads, PortError> {
                Ok(Self::Uploads::default())
            }

            fn content_store(&self) -> Result<Self::Content, PortError> {
                Ok(StubContentStore::new(self.number))
            }

            fn action_store(
                &self,
                environment: &gang_types::EnvironmentName,
            ) -> Result<Self::Actions, PortError> {
                Ok(StubActionStore::new(self.number, environment))
            }

            fn worker_access(&self) -> StoreAccess {
                $access
            }

            async fn measured_usage(&self) -> Result<Option<MeasuredUsage>, PortError> {
                Ok(None)
            }
        }
    };
}

cache_plugin!(CacheDisk, StoreAccess::ViaController);
cache_plugin!(CacheCloud, StoreAccess::Direct);

macro_rules! signer_plugin {
    ($plugin:ident) => {
        numbered_plugin!($plugin);

        impl CertificateSignerPort for $plugin {
            fn algorithm(&self) -> SignatureAlgorithm {
                SignatureAlgorithm::EcdsaP256Sha256
            }

            async fn public_key(&self) -> Result<Vec<u8>, PortError> {
                Ok(self.number.to_le_bytes().to_vec())
            }

            async fn sign(&self, message: &[u8]) -> Result<Vec<u8>, PortError> {
                Ok([&self.number.to_le_bytes()[..], message].concat())
            }
        }
    };
}

signer_plugin!(SignerKms);
signer_plugin!(SignerFile);

/// A scheduler stub whose controller endpoints derive from its `number`.
pub struct Stub {
    number: u32,
    endpoints: ControllerEndpoints,
    history: Mutex<Vec<LearnedHistory>>,
}

impl Plugin for Stub {
    type Config = NumberConfig;

    fn build(config: NumberConfig, _context: &PluginContext<'_>) -> Result<Self, PortError> {
        Ok(Self {
            number: config.number,
            endpoints: controller_endpoints(config.number)?,
            history: Mutex::new(Vec::new()),
        })
    }
}

fn controller_endpoints(number: u32) -> Result<ControllerEndpoints, PortError> {
    Ok(ControllerEndpoints {
        worker: Url::parse(&format!("grpc://worker-{number}.example:9090"))
            .map_err(PortError::backend)?,
    })
}

/// Process-lifetime worker stub returned by [`Stub::open_worker`].
pub struct StubWorker;

impl SchedulerWorker for StubWorker {
    async fn run<C: ContentStore, Ac: ActionStore>(
        self,
        _stores: WorkerStores<C, Ac>,
        _tls: WorkerTls<'_>,
        _stop: impl Future<Output = ()> + Send,
    ) -> Result<Self, PortError> {
        Ok(self)
    }

    async fn close(self) {}
}

impl SchedulerPort for Stub {
    type Worker = StubWorker;
    async fn operation_attribution(
        &self,
        _id: gang_types::OperationId,
    ) -> Result<Option<gang_spi::OperationAttribution>, PortError> {
        Ok(None)
    }

    fn learned_history_byte_limit(&self) -> Result<NonZeroUsize, PortError> {
        Ok(NonZeroUsize::MAX)
    }

    async fn learned_history(
        &self,
        now: Timestamp,
        into: &mut Vec<LearnedHistory>,
    ) -> Result<(), PortError> {
        into.clear();
        into.extend(
            self.history
                .lock()
                .iter()
                .filter(|record| record.expires_at > now)
                .cloned(),
        );
        Ok(())
    }

    async fn restore_learned_history(
        &self,
        now: Timestamp,
        records: &[LearnedHistory],
    ) -> Result<(), PortError> {
        let mut history = self.history.lock();
        history.clear();
        history.extend(
            records
                .iter()
                .filter(|record| {
                    record.expires_at > now
                        && matches!(
                            record.key.kind,
                            RecordKind::ResourceHistory | RecordKind::DurationHistory
                        )
                })
                .cloned(),
        );
        Ok(())
    }

    async fn snapshot(&self, into: &mut SchedulerSnapshot) -> Result<(), PortError> {
        into.workers.clear();
        // An empty worker list is sorted by id.
        into.queued.clear();
        into.executing.clear();
        into.completed = 0;
        into.stores.clear();
        into.source_rates.clear();
        into.source_rates_at = Tick::ORIGIN;
        into.cordons.clear();
        into.observed_capacity.clear();
        let candidates = FleetSet::prefix(1).map_err(PortError::backend)?;
        into.queued.push(QueuedDemand {
            environment: None,
            source: None,
            candidates,
            resources: ActionResources::default(),
            queued_since: Timestamp::UNIX_EPOCH,
            priority: i32::try_from(self.number).map_err(PortError::backend)?,
            expected: None,
        });
        Ok(())
    }

    async fn actions(
        &self,
        _limits: ListingLimits,
        into: &mut ActionsView,
    ) -> Result<(), PortError> {
        into.running.clear();
        into.queued.clear();
        into.truncated_running = 0;
        into.truncated_queued = 0;
        Ok(())
    }

    async fn set_draining(
        &self,
        _fleet: &FleetName,
        _instance: &InstanceId,
        _draining: bool,
    ) -> Result<(), PortError> {
        Err(PortError::unavailable("scheduler stub is not serving"))
    }

    async fn replace_instance(
        &self,
        _fleet: &FleetName,
        _instance: &InstanceId,
    ) -> Result<(), PortError> {
        Err(PortError::unavailable("scheduler stub is not serving"))
    }

    async fn retain_drains(
        &self,
        _now: Tick,
        _grace: std::time::Duration,
        _live: &[(&FleetName, &FleetSupply)],
    ) -> Result<(), PortError> {
        Err(PortError::unavailable("scheduler stub is not serving"))
    }

    fn endpoints(&self) -> ControllerEndpoints {
        self.endpoints.clone()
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
        _spec: &ControllerSpec<'_>,
        _connections: ControllerConnections<P, W, A>,
        _stores: ControllerStores<C, Ac, U>,
        ready: ControllerReady,
    ) -> Result<(), PortError> {
        ready.signal();
        Ok(())
    }

    async fn hand_off(&self, _into: &mut ControllerDrain) -> Result<(), PortError> {
        Err(PortError::unavailable("scheduler stub is not serving"))
    }

    async fn open_worker(
        &self,
        _spec: &WorkerSpec,
        _fast_cas_lock: Option<gang_os::DirectoryLock>,
    ) -> Result<Self::Worker, PortError> {
        Ok(StubWorker)
    }
}

/// The in-test database plugin.
pub struct Memory {
    state: Mutex<MemoryState>,
}

#[derive(Default)]
struct MemoryState {
    certificates: BTreeMap<CertSerial, IssuedCertRecord>,
    principals: BTreeMap<Identity, PrincipalRecord>,
    revocation_epoch: u64,
    lease: Option<MemoryLease>,
    candidate_counter: u64,
    controller_hosts: BTreeMap<InstanceId, CandidateGeneration>,
    records: BTreeMap<RecordKey, Record>,
}

struct MemoryLease {
    holder: Option<ControllerId>,
    epoch: LeaseEpoch,
    expires_at: Timestamp,
    record_sequence: u64,
    holder_priority: Option<CandidatePriority>,
    holder_priority_epoch: LeaseEpoch,
    request: Option<(LeaseCandidate, LeaseEpoch, Timestamp)>,
}

impl Plugin for Memory {
    type Config = NumberConfig;

    fn build(config: NumberConfig, _context: &PluginContext<'_>) -> Result<Self, PortError> {
        let principal =
            Principal::try_new(format!("db-{}", config.number)).map_err(PortError::backend)?;
        let record = IssuedCertRecord {
            serial: CertSerial::try_new("01").map_err(PortError::backend)?,
            identity: Identity::new(
                ProviderName::try_new("corp").map_err(PortError::backend)?,
                principal,
            ),
            issued_at: Timestamp::UNIX_EPOCH,
            expires_at: Timestamp::from_unix_millis(1),
            status: CertStatus::Revoked {
                at: Timestamp::UNIX_EPOCH,
            },
        };
        let mut state = MemoryState::default();
        state.certificates.insert(record.serial.clone(), record);
        Ok(Self {
            state: Mutex::new(state),
        })
    }
}

impl StateRepositoryPort for Memory {
    async fn record_issued(&self, record: &IssuedCertRecord) -> Result<(), PortError> {
        let mut state = self.state.lock();
        if state.certificates.contains_key(&record.serial) {
            return Err(PortError::backend(std::io::Error::other(
                "duplicate certificate",
            )));
        }
        state
            .certificates
            .insert(record.serial.clone(), record.clone());
        Ok(())
    }

    async fn certificate(
        &self,
        serial: &CertSerial,
    ) -> Result<Option<IssuedCertRecord>, PortError> {
        Ok(self.state.lock().certificates.get(serial).cloned())
    }

    async fn revoke(
        &self,
        serial: &CertSerial,
        at: Timestamp,
    ) -> Result<IssuedCertRecord, PortError> {
        let mut state = self.state.lock();
        let next = state.revocation_epoch.checked_add(1).ok_or_else(|| {
            PortError::backend(std::io::Error::other("revocation epoch overflow"))
        })?;
        let record = state
            .certificates
            .get_mut(serial)
            .ok_or_else(|| PortError::NotFound(Subject::Certificate(serial.clone())))?;
        if record.status == CertStatus::Active {
            record.status = CertStatus::Revoked { at };
        }
        let record = record.clone();
        state.revocation_epoch = next;
        Ok(record)
    }

    async fn revoked(&self) -> Result<Vec<IssuedCertRecord>, PortError> {
        let mut records: Vec<_> = self
            .state
            .lock()
            .certificates
            .values()
            .filter(|record| matches!(record.status, CertStatus::Revoked { .. }))
            .cloned()
            .collect();
        records.sort_by_key(|record| match record.status {
            CertStatus::Revoked { at } => (at, record.serial.clone()),
            CertStatus::Active => (Timestamp::UNIX_EPOCH, record.serial.clone()),
        });
        Ok(records)
    }

    async fn certificates_of(
        &self,
        identity: &Identity,
    ) -> Result<Vec<IssuedCertRecord>, PortError> {
        let mut records: Vec<_> = self
            .state
            .lock()
            .certificates
            .values()
            .filter(|record| record.identity == *identity && record.status == CertStatus::Active)
            .cloned()
            .collect();
        records.sort_by(|a, b| (a.issued_at, &a.serial).cmp(&(b.issued_at, &b.serial)));
        Ok(records)
    }

    async fn certificates(
        &self,
        after: Option<&CertSerial>,
        limit: NonZeroUsize,
        into: &mut Vec<IssuedCertRecord>,
    ) -> Result<bool, PortError> {
        let state = self.state.lock();
        let mut records = state
            .certificates
            .values()
            .filter(|record| after.is_none_or(|after| record.serial > *after));
        into.clear();
        into.extend(records.by_ref().take(limit.get()).cloned());
        Ok(records.next().is_some())
    }

    async fn revocation_epoch(&self) -> Result<RevocationEpoch, PortError> {
        Ok(RevocationEpoch::new(self.state.lock().revocation_epoch))
    }

    async fn record_scaling_event(
        &self,
        _event: &ScalingAuditEvent,
    ) -> Result<ScalingEventSeq, PortError> {
        Ok(ScalingEventSeq::new(1))
    }

    async fn scaling_events(
        &self,
        _since: ScalingEventSeq,
        _before: Option<ScalingEventSeq>,
        _limit: NonZeroUsize,
        into: &mut Vec<RecordedScalingEvent>,
    ) -> Result<bool, PortError> {
        into.clear();
        Ok(false)
    }

    async fn observe_principal(&self, identity: &Identity, at: Timestamp) -> Result<(), PortError> {
        let mut state = self.state.lock();
        let record = state
            .principals
            .entry(identity.clone())
            .or_insert_with(|| PrincipalRecord {
                identity: identity.clone(),
                first_seen: at,
                last_seen: at,
                revoked_at: None,
            });
        record.last_seen = record.last_seen.max(at);
        Ok(())
    }

    async fn principal(&self, identity: &Identity) -> Result<Option<PrincipalRecord>, PortError> {
        Ok(self.state.lock().principals.get(identity).cloned())
    }

    async fn revoke_principal(
        &self,
        identity: &Identity,
        at: Timestamp,
    ) -> Result<PrincipalRecord, PortError> {
        let mut state = self.state.lock();
        let next = state.revocation_epoch.checked_add(1).ok_or_else(|| {
            PortError::backend(std::io::Error::other("revocation epoch overflow"))
        })?;
        let record = state
            .principals
            .entry(identity.clone())
            .or_insert_with(|| PrincipalRecord {
                identity: identity.clone(),
                first_seen: at,
                last_seen: at,
                revoked_at: None,
            });
        record.revoked_at.get_or_insert(at);
        let record = record.clone();
        state.revocation_epoch = next;
        Ok(record)
    }

    async fn restore_principal(&self, identity: &Identity) -> Result<PrincipalRecord, PortError> {
        let mut state = self.state.lock();
        let next = state.revocation_epoch.checked_add(1).ok_or_else(|| {
            PortError::backend(std::io::Error::other("revocation epoch overflow"))
        })?;
        let record = state
            .principals
            .get_mut(identity)
            .ok_or_else(|| PortError::NotFound(Subject::Principal(identity.clone())))?;
        record.revoked_at = None;
        let record = record.clone();
        state.revocation_epoch = next;
        Ok(record)
    }

    async fn revoked_principals(&self) -> Result<Vec<PrincipalRecord>, PortError> {
        let mut records: Vec<_> = self
            .state
            .lock()
            .principals
            .values()
            .filter(|record| record.revoked_at.is_some())
            .cloned()
            .collect();
        records.sort_by(|a, b| (a.revoked_at, &a.identity).cmp(&(b.revoked_at, &b.identity)));
        Ok(records)
    }

    async fn principals(
        &self,
        after: Option<&gang_types::Identity>,
        limit: NonZeroUsize,
        only_revoked: bool,
        into: &mut Vec<PrincipalRecord>,
    ) -> Result<bool, PortError> {
        let state = self.state.lock();
        let mut records = state.principals.values().filter(|record| {
            after.is_none_or(|after| record.identity > *after)
                && (!only_revoked || record.revoked_at.is_some())
        });
        into.clear();
        into.extend(records.by_ref().take(limit.get()).cloned());
        Ok(records.next().is_some())
    }
}

impl LeaderLeasePort for Memory {
    async fn register_candidate(
        &self,
        holder: &ControllerId,
        host: &ControllerHostIdentity,
    ) -> Result<LeaseCandidate, PortError> {
        let mut state = self.state.lock();
        let priority = match host {
            ControllerHostIdentity::Persistent(instance) => {
                let generation = if let Some(generation) = state.controller_hosts.get(instance) {
                    *generation
                } else {
                    state.candidate_counter = state
                        .candidate_counter
                        .checked_add(1)
                        .ok_or_else(|| PortError::backend("candidate generation overflow"))?;
                    let generation = CandidateGeneration::new(state.candidate_counter);
                    state.controller_hosts.insert(instance.clone(), generation);
                    generation
                };
                CandidatePriority::registered(generation)
            }
            ControllerHostIdentity::Launched { at, instance } => {
                CandidatePriority::launched(*at, instance)
            }
        };
        Ok(LeaseCandidate {
            holder: holder.clone(),
            priority,
        })
    }

    async fn acquire(
        &self,
        candidate: &LeaseCandidate,
        now: Timestamp,
        stale_before: Timestamp,
        expires_at: Timestamp,
        takeover: Takeover,
    ) -> Result<Acquisition, PortError> {
        let mut state = self.state.lock();
        if let Some(row) = state.lease.as_mut() {
            let effective = row
                .holder_priority
                .as_ref()
                .filter(|_| row.holder_priority_epoch == row.epoch);
            let live_request = row
                .request
                .as_ref()
                .filter(|(_, epoch, expiry)| *epoch == row.epoch && *expiry > now);
            let blocked = row.holder.is_some() && row.expires_at >= stale_before;
            if blocked {
                let holder = row.holder.as_ref().expect("blocked requires holder");
                let eligible = candidate.holder != *holder
                    && effective.is_none_or(|priority| candidate.priority > *priority);
                let held = Lease {
                    holder: holder.clone(),
                    epoch: row.epoch,
                    expires_at: row.expires_at,
                };
                if eligible
                    && takeover == Takeover::Request
                    && live_request.is_none_or(|(pending, _, _)| {
                        pending == candidate || candidate.priority > pending.priority
                    })
                {
                    row.request = Some((candidate.clone(), row.epoch, expires_at));
                }
                return Ok(if eligible && row.expires_at > now {
                    Acquisition::Contending(held)
                } else {
                    Acquisition::Held(held)
                });
            }
            if let Some((pending, _, _)) = live_request
                && pending != candidate
                && !(takeover == Takeover::Request && candidate.priority > pending.priority)
            {
                return Ok(Acquisition::Reserved);
            }
        }
        let epoch = state
            .lease
            .as_ref()
            .map_or(0, |row| row.epoch.get())
            .checked_add(1)
            .ok_or_else(|| PortError::backend("controller lease epoch overflow"))?;
        let lease = Lease {
            holder: candidate.holder.clone(),
            epoch: LeaseEpoch::new(epoch),
            expires_at,
        };
        state.lease = Some(MemoryLease {
            holder: Some(candidate.holder.clone()),
            epoch: lease.epoch,
            expires_at,
            record_sequence: 0,
            holder_priority: Some(candidate.priority.clone()),
            holder_priority_epoch: lease.epoch,
            request: None,
        });
        Ok(Acquisition::Acquired(lease))
    }

    async fn renew(
        &self,
        lease: &Lease,
        now: Timestamp,
        expires_at: Timestamp,
    ) -> Result<Renewal, PortError> {
        let mut state = self.state.lock();
        match state.lease.as_mut() {
            Some(row) if row.holder.as_ref() == Some(&lease.holder) && row.epoch == lease.epoch => {
                row.expires_at = expires_at;
                let renewed = Lease {
                    holder: lease.holder.clone(),
                    epoch: row.epoch,
                    expires_at,
                };
                let yielding = row
                    .request
                    .as_ref()
                    .is_some_and(|(candidate, epoch, expiry)| {
                        *epoch == row.epoch
                            && *expiry > now
                            && candidate.holder != lease.holder
                            && row
                                .holder_priority
                                .as_ref()
                                .filter(|_| row.holder_priority_epoch == row.epoch)
                                .is_none_or(|priority| candidate.priority > *priority)
                    });
                Ok(if yielding {
                    Renewal::YieldRequested(renewed)
                } else {
                    Renewal::Renewed(renewed)
                })
            }
            _ => Ok(Renewal::Lost),
        }
    }

    async fn release(&self, lease: &Lease) -> Result<(), PortError> {
        let mut state = self.state.lock();
        if let Some(current) = state.lease.as_mut()
            && current.holder.as_ref() == Some(&lease.holder)
            && current.epoch == lease.epoch
        {
            current.holder = None;
        }
        Ok(())
    }
}

impl ExpiringRecordPort for Memory {
    async fn records(
        &self,
        kind: RecordKind,
        after: Option<RecordId>,
        limit: NonZeroUsize,
        now: Timestamp,
        into: &mut Vec<(RecordId, Record)>,
    ) -> Result<bool, PortError> {
        let state = self.state.lock();
        into.clear();
        let start = after.map_or(
            std::ops::Bound::Included(RecordKey {
                kind,
                id: RecordId::new([0; 32]),
            }),
            |id| std::ops::Bound::Excluded(RecordKey { kind, id }),
        );
        for (key, record) in state.records.range((start, std::ops::Bound::Unbounded)) {
            if key.kind != kind {
                break;
            }
            if record.expires_at <= now {
                continue;
            }
            if into.len() == limit.get() {
                return Ok(true);
            }
            into.push((key.id, record.clone()));
        }
        Ok(false)
    }

    async fn apply(
        &self,
        lease: &Lease,
        sequence: RecordBatchSeq,
        version: RecordVersion,
        now: Timestamp,
        changes: &[RecordChange<'_>],
    ) -> Result<ApplyRecords, PortError> {
        validate_record_changes(changes).map_err(PortError::backend)?;
        let mut state = self.state.lock();
        for change in changes {
            if let RecordChange::PutIfVersion { key, expected, .. } = change {
                let matches = match (state.records.get(key), expected) {
                    (None, None) => true,
                    (Some(record), Some(expected)) => {
                        record.version == *expected && now < record.expires_at
                    }
                    _ => false,
                };
                if !matches {
                    return Ok(ApplyRecords::Fenced);
                }
            }
        }
        let Some(row) = state.lease.as_mut().filter(|row| {
            row.holder.as_ref() == Some(&lease.holder)
                && row.epoch == lease.epoch
                && row.expires_at > now
                && row.record_sequence < sequence.get()
        }) else {
            return Ok(ApplyRecords::Fenced);
        };
        row.record_sequence = sequence.get();
        for change in changes {
            match *change {
                RecordChange::Put {
                    key,
                    body,
                    expires_at,
                }
                | RecordChange::PutIfVersion {
                    key,
                    body,
                    expires_at,
                    ..
                } => {
                    state.records.insert(
                        key,
                        Record {
                            body: body.to_vec(),
                            version,
                            expires_at,
                        },
                    );
                }
                RecordChange::Delete { key } => {
                    state.records.remove(&key);
                }
            }
        }
        Ok(ApplyRecords::Applied)
    }

    async fn insert(
        &self,
        records: &[(RecordKey, &[u8])],
        version: RecordVersion,
        now: Timestamp,
        expires_at: Timestamp,
    ) -> Result<Insert, PortError> {
        let mut state = self.state.lock();
        if records
            .iter()
            .enumerate()
            .any(|(index, (key, _))| records[..index].iter().any(|(previous, _)| previous == key))
        {
            return Ok(Insert::Exists);
        }
        if records.iter().any(|(key, _)| {
            state
                .records
                .get(key)
                .is_some_and(|record| now < record.expires_at)
        }) {
            return Ok(Insert::Exists);
        }
        for (key, body) in records {
            state.records.insert(
                *key,
                Record {
                    body: body.to_vec(),
                    version,
                    expires_at,
                },
            );
        }
        Ok(Insert::Inserted)
    }

    async fn get(&self, key: &RecordKey, now: Timestamp) -> Result<Option<Record>, PortError> {
        Ok(self
            .state
            .lock()
            .records
            .get(key)
            .filter(|record| now < record.expires_at)
            .cloned())
    }

    async fn replace(
        &self,
        key: &RecordKey,
        version: RecordVersion,
        body: &[u8],
        now: Timestamp,
        expires_at: Timestamp,
    ) -> Result<Replace, PortError> {
        let mut state = self.state.lock();
        let Some(record) = state
            .records
            .get_mut(key)
            .filter(|record| now < record.expires_at && record.version == version)
        else {
            return Ok(Replace::Stale);
        };
        let next = version
            .get()
            .checked_add(1)
            .ok_or_else(|| PortError::backend(std::io::Error::other("record version overflow")))?;
        let version = RecordVersion::new(next);
        *record = Record {
            body: body.to_vec(),
            version,
            expires_at,
        };
        Ok(Replace::Replaced(version))
    }

    async fn remove(
        &self,
        key: &RecordKey,
        version: RecordVersion,
        now: Timestamp,
    ) -> Result<Remove, PortError> {
        let mut state = self.state.lock();
        if state
            .records
            .get(key)
            .is_some_and(|record| now < record.expires_at && record.version == version)
        {
            state.records.remove(key);
            return Ok(Remove::Removed);
        }
        Ok(Remove::Stale)
    }

    async fn purge(&self, now: Timestamp) -> Result<(), PortError> {
        self.state
            .lock()
            .records
            .retain(|_, record| now < record.expires_at);
        Ok(())
    }
}

macro_rules! sandbox_port {
    ($plugin:ident, $binds_ro:expr) => {
        impl ActionIsolationPort for $plugin {
            fn environment(&self) -> &gang_types::ActionEnvironment {
                &self.environment
            }

            fn supports_tree_cache(&self) -> bool {
                $binds_ro
            }

            fn supports_lazy_inputs(&self) -> bool {
                $binds_ro
            }

            async fn start(
                &self,
                _spec: &ActionExecutionSpec<'_>,
            ) -> Result<SandboxedAction, PortError> {
                let number = i32::try_from(self.number).map_err(PortError::backend)?;
                Ok(SandboxedAction::new(async move {
                    Ok(ActionExecutionOutcome::Exited(number))
                }))
            }
        }
    };
}

/// Configuration for the direct sandbox.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, gang_types::WorkerReads)]
#[worker_reads(controller = "a test plugin: no worker runs it")]
#[serde(deny_unknown_fields)]
pub struct DirectConfig {
    /// The number its actions exit with.
    pub number: u32,
    /// The action environment the sandbox provides.
    pub environment: gang_types::ActionEnvironment,
}

impl SandboxPrograms for DirectConfig {
    fn supports_capability(&self, _: gang_types::Capability) -> bool {
        false
    }

    fn try_for_each_program<E>(
        &mut self,
        _: &mut impl FnMut(&mut PathBuf) -> Result<(), E>,
    ) -> Result<(), E> {
        Ok(())
    }

    fn try_for_each_root<E>(
        &mut self,
        _: &mut impl FnMut(&mut gang_types::AbsolutePathBuf) -> Result<(), E>,
    ) -> Result<(), E> {
        Ok(())
    }
}

/// A direct sandbox with configured behavior.
pub struct Direct {
    number: u32,
    environment: gang_types::ActionEnvironment,
}

impl Plugin for Direct {
    type Config = DirectConfig;

    fn build(config: DirectConfig, _: &PluginContext<'_>) -> Result<Self, PortError> {
        Ok(Self {
            number: config.number,
            environment: config.environment,
        })
    }
}

sandbox_port!(Direct, false);

/// The `[sandbox.boxed]` section: the number its actions exit with, and the program that runs it.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, gang_types::WorkerReads)]
#[worker_reads(controller = "a test plugin: no worker runs it")]
#[serde(deny_unknown_fields)]
pub struct BoxedConfig {
    /// The number the boxed plugin's actions exit with.
    pub number: u32,
    /// The action environment the sandbox provides.
    pub environment: gang_types::ActionEnvironment,
    /// The program the boxed action runs; empty when the section omits it.
    #[serde(default)]
    pub program: PathBuf,
}

impl SandboxPrograms for BoxedConfig {
    fn supports_capability(&self, _: gang_types::Capability) -> bool {
        false
    }

    fn try_for_each_program<E>(
        &mut self,
        visit: &mut impl FnMut(&mut PathBuf) -> Result<(), E>,
    ) -> Result<(), E> {
        visit(&mut self.program)
    }

    fn try_for_each_root<E>(
        &mut self,
        _visit: &mut impl FnMut(&mut gang_types::AbsolutePathBuf) -> Result<(), E>,
    ) -> Result<(), E> {
        Ok(())
    }
}

/// The sandbox plugin whose section names the program that runs it.
pub struct Boxed {
    number: u32,
    environment: gang_types::ActionEnvironment,
}

impl Plugin for Boxed {
    type Config = BoxedConfig;

    fn build(config: BoxedConfig, _context: &PluginContext<'_>) -> Result<Self, PortError> {
        Ok(Self {
            number: config.number,
            environment: config.environment,
        })
    }
}

sandbox_port!(Boxed, true);

numbered_plugin!(Token);

impl ProofVerifierPort for Token {
    async fn verify(&self, proof: &Proof) -> Result<Principal, PortError> {
        if proof.expose() == "forged" {
            return Err(PortError::refused(Rejection::InvalidProof));
        }
        Principal::try_new(format!("{}:{}", proof.expose(), self.number))
            .map_err(PortError::backend)
    }
}

impl LoginPort for Token {
    async fn begin_login(&self, request: &LoginRequest<'_>) -> Result<LoginChallenge, PortError> {
        let mut authorization_url = request.redirect_uri.clone();
        let query = format!("n={}&state={}", self.number, self.number);
        authorization_url.set_query(Some(query.as_str()));
        Ok(LoginChallenge {
            authorization_url,
            state: self.number.to_string(),
            session: LoginSession::new(self.number.to_string()),
        })
    }

    async fn complete_login(
        &self,
        session: LoginSession,
        _callback_url: &Url,
    ) -> Result<LoginGrant, PortError> {
        let proof = Proof::new(session.expose());
        let principal = self.verify(&proof).await?;
        Ok(LoginGrant {
            proof,
            principal,
            refresh_token: None,
        })
    }

    async fn renew(
        &self,
        _refresh_token: &RefreshToken,
        _client: Option<&LoginClient>,
    ) -> Result<LoginGrant, PortError> {
        Err(PortError::Unsupported { operation: "renew" })
    }

    fn login(&self) -> LoginSupport {
        LoginSupport::Interactive
    }
}

/// Implements [`CredentialLifecyclePort`] for a plugin that issues and revokes nothing.
macro_rules! no_credentials {
    ($plugin:ident) => {
        impl CredentialLifecyclePort for $plugin {
            async fn issue_certificate<H: AuthenticationHost>(
                &self,
                _host: &H,
                _request: &CertificateIssue<'_>,
            ) -> Result<IssuedCertificate, PortError> {
                Err(PortError::Unsupported {
                    operation: "issue_certificate",
                })
            }

            async fn issue_token<H: AuthenticationHost>(
                &self,
                _host: &H,
                _request: &TokenIssue<'_>,
            ) -> Result<IssuedToken, PortError> {
                Err(PortError::Unsupported {
                    operation: "issue_token",
                })
            }

            async fn issue_session<H: AuthenticationHost>(
                &self,
                _host: &H,
                _request: &TokenIssue<'_>,
                _expires_at: gang_clock::Timestamp,
            ) -> Result<IssuedToken, PortError> {
                Err(PortError::Unsupported {
                    operation: "issue_session",
                })
            }

            async fn revoke_certificates<H: AuthenticationHost>(
                &self,
                _host: &H,
                _target: &CertificateTarget<'_>,
            ) -> Result<Vec<IssuedCertRecord>, PortError> {
                Err(PortError::Unsupported {
                    operation: "revoke_certificates",
                })
            }

            async fn revoked_serials<H: AuthenticationHost>(
                &self,
                _host: &H,
            ) -> Result<Vec<CertSerial>, PortError> {
                Err(PortError::Unsupported {
                    operation: "revoked_serials",
                })
            }
        }
    };
}

/// The `[authentication.clients.tls]`-style section of [`AuthTls`]: a number, and the identity
/// provider it names.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, gang_types::WorkerReads)]
#[worker_reads(controller = "a test plugin: no worker runs it")]
#[serde(deny_unknown_fields)]
pub struct AuthTlsConfig {
    /// The number that the `AuthTls` plugin's ports report.
    pub number: u32,
}

/// The identity provider [`AuthTlsConfig`] names; a static so `providers` can return a reference.
static EXAMPLE_IDP: std::sync::LazyLock<ProviderName> = std::sync::LazyLock::new(|| {
    ProviderName::try_new("example-idp").expect("the example provider is a valid name")
});

impl AuthenticationSettings for AuthTlsConfig {
    fn requires_tls(&self) -> bool {
        true
    }

    fn providers(&self) -> &[ProviderName] {
        std::slice::from_ref(&EXAMPLE_IDP)
    }
}

impl MemorySettings for AuthTlsConfig {
    fn declared_memory(&self) -> Bytes {
        Bytes::new(0)
    }
}

/// An authentication plugin that needs TLS and identifies callers by mTLS certificate.
pub struct AuthTls;

impl Plugin for AuthTls {
    type Config = AuthTlsConfig;

    fn build(_config: AuthTlsConfig, _context: &PluginContext<'_>) -> Result<Self, PortError> {
        Ok(Self)
    }
}

impl AuthenticationPort for AuthTls {
    fn scheme(&self) -> Scheme {
        Scheme::Mtls
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }

    fn client_certificates(&self) -> ClientCertificates {
        ClientCertificates::Required
    }

    async fn authenticate<H: gang_spi::AuthenticationVerifier>(
        &self,
        _host: &H,
        _evidence: &Evidence<'_>,
    ) -> Result<Option<Authenticated>, PortError> {
        Ok(None)
    }
}

no_credentials!(AuthTls);

/// The `[authentication.clients.none]`-style section of [`AuthOpen`]: a number.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, gang_types::WorkerReads)]
#[worker_reads(controller = "a test plugin: no worker runs it")]
#[serde(deny_unknown_fields)]
pub struct AuthOpenConfig {
    /// The number that the `AuthOpen` plugin's ports report.
    pub number: u32,
}

impl AuthenticationSettings for AuthOpenConfig {
    fn requires_tls(&self) -> bool {
        false
    }
}

impl MemorySettings for AuthOpenConfig {
    fn declared_memory(&self) -> Bytes {
        Bytes::new(0)
    }
}

/// An authentication plugin that takes no credentials and needs no TLS.
pub struct AuthOpen;

impl Plugin for AuthOpen {
    type Config = AuthOpenConfig;

    fn build(_config: AuthOpenConfig, _context: &PluginContext<'_>) -> Result<Self, PortError> {
        Ok(Self)
    }
}

impl AuthenticationPort for AuthOpen {
    fn scheme(&self) -> Scheme {
        Scheme::None
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }

    fn client_certificates(&self) -> ClientCertificates {
        ClientCertificates::Never
    }

    async fn authenticate<H: gang_spi::AuthenticationVerifier>(
        &self,
        _host: &H,
        _evidence: &Evidence<'_>,
    ) -> Result<Option<Authenticated>, PortError> {
        Ok(None)
    }
}

no_credentials!(AuthOpen);
