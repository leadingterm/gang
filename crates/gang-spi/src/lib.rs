//! Capability ports and the compile-time plugin contract for Gang.
//!
//! A backend implements [`Plugin`] and the ports of its domain; `gang-main` composes the
//! backends with [`compose!`]. Ports are declared with [`port`] and native `async fn`.
//!
//! ```
//! use gang_spi::{Plugin, PluginContext, PortError};
//! use serde::{Deserialize, Serialize};
//!
//! struct Echo;
//!
//! #[derive(Debug, Deserialize, Serialize, gang_types::WorkerReads)]
//! #[worker_reads(controller = "an example plugin: no worker runs it")]
//! #[serde(deny_unknown_fields)]
//! struct EchoConfig {}
//!
//! impl Plugin for Echo {
//!     type Config = EchoConfig;
//!
//!     fn build(_config: EchoConfig, _context: &PluginContext<'_>) -> Result<Self, PortError> {
//!         Ok(Self)
//!     }
//! }
//!
//! let context = PluginContext {
//!     config_path: std::path::Path::new("gang.toml"),
//! };
//! assert!(Echo::build(EchoConfig {}, &context).is_ok());
//! ```

mod action_report;
mod authentication_port;
mod blob_store;
mod cache_port;
mod candidate_priority;
mod capability_probe;
mod completion_rates;
mod counter;
mod credential_port;
mod errors;
mod expiring_port;
mod fence;
mod fleet_options;
mod host_port;
mod identity_port;
mod infrastructure;
mod isolation_port;
mod kill;
mod lease_port;
mod lifecycle_port;
mod limits_port;
mod observation_port;
mod operation;
mod plugin;
mod private;
mod provisioner_port;
mod repository_port;
mod scheduler_port;
mod schema;
mod scratch_port;
mod signer_port;
mod stored_scaling;
mod upload_store;

pub use action_report::{ActionReport, ReportedAction};
pub use authentication_port::{
    Authenticated, AuthenticationHost, AuthenticationPort, AuthenticationVerifier,
    AuthorityRequest, Capabilities, CertificateIssue, CertificateTarget, ClientCertificates,
    CredentialLifecyclePort, Evidence, IssuedCertificate, IssuedToken, Peer, Scheme, TokenIssue,
};
pub use blob_store::{ActionRead, ActionStore, BlobStream, ByteRange, ContentStore};
pub use cache_port::{CacheFlush, CacheStorePort, MeasuredUsage, checkpoint_cache};
pub use candidate_priority::{CandidatePriority, CandidatePriorityRef};
pub use capability_probe::{CapabilityProbe, HostProbe, ProbeFailure};
pub use completion_rates::{CompletionRates, NonNegativeFinite, ResourceRates};
pub use credential_port::WorkloadCredentialPort;
pub use errors::{
    BoxedError, BuildError, CacheDirectoryLocked, CandidatePriorityError, PortError, Rejection,
    Subject,
};
pub use expiring_port::{
    ApplyRecords, ExpiringRecordPort, Insert, MAX_RECORD_BODY_BYTES,
    MAX_RECORD_BODY_BYTES_PER_BATCH, MAX_RECORD_CHANGES, Record, RecordBatchError, RecordBatchSeq,
    RecordChange, RecordId, RecordKey, RecordKind, RecordVersion, Remove, Replace,
    validate_record_changes,
};
pub use fence::{Deadline, Fence, Held, Keeper, LeaseLapsed, RunError, Work};
pub use fleet_options::{FleetOptions, OptionSpec};
pub use gang_macros::{FleetOptions, PortFailure, compose, port};
pub use host_port::{ControllerHostIdentity, ControllerIdentityPort};
pub use identity_port::{
    LoginChallenge, LoginClient, LoginGrant, LoginPort, LoginRequest, LoginSupport,
    ProofVerifierPort, VerifiedEc2Worker,
};
pub use infrastructure::{
    FleetInfrastructureEvent, InfrastructureEvent, InfrastructureEventKind,
    InfrastructureInterruptionAction, InfrastructureTerminationReason,
};
pub use isolation_port::{
    ActionCommand, ActionExecutionOutcome, ActionExecutionSpec, ActionIsolationPort,
    EXEC_LINK_NAME, EagerAttempt, MAX_EPHEMERAL_DIRS, MAX_RO_BINDS, MountedWork, NETWORK_ENV,
    NetworkAccess, OVERLAY_WORK_DIR, RESET_LINK_NAME, ReadOnlyTree, SandboxedAction, Termination,
    Workspace,
};
pub use kill::{KillAcknowledgement, KillReason, KillTermination};
pub use lease_port::{
    Acquisition, CandidateGeneration, ControllerId, LeaderLeasePort, Lease, LeaseCandidate,
    LeaseEpoch, Renewal, Takeover,
};
pub use lifecycle_port::{InstanceIdentity, NodeLifecyclePort, PreemptionNotice, WorkerEvacuation};
pub use limits_port::{
    ACTION_CGROUP_ROOT, ACTION_POOL_PREFIX, ActionLimits, ActionLimitsPort, ActionMemoryPool,
    ActionScope, ActionTaskScopes, ActionUsage, CGROUP_POOL_FILE, CPU_COUNT_ENV, CgroupCleanup,
    CgroupRetryInterval, EXEC_RUNTIME_TASKS, GUARD_LINK_NAME, GUARD_READY, GUARD_RUNTIME_TASKS,
    JOIN_LINK_NAME, JOIN_RUNTIME_TASKS, MEMORY_KB_ENV, SIDE_CHANNEL_FILE_ENV,
};
pub use observation_port::{
    Call, CallOutcome, ConnectionCounts, Delivery, Executed, ExecutionTimes, Observation,
    ObservationSink, Observations, Origin, Phase, PublicConnectionCount, QueueEnd, Queued, Rpc,
    Traffic, Transferred,
};
pub use operation::{
    AttemptAttribution, AttemptMeasurement, AttemptOutcome, InputHydration, InputSource,
    OperationAttribution,
};
pub use plugin::{Plugin, PluginContext, SandboxPrograms};
pub use private::__private;
pub use provisioner_port::{
    CapacityChange, FleetIncarnation, FleetInstance, FleetMutationUnsettled, FleetSupply,
    InstanceExit, InstanceGeneration, LaunchFailure, LaunchTemplateVersion, ProvisionerPort,
    RecoveryHealth, RecoveryMember, RemovalCause, RemovalIntent, RemovalProgress, ServerEndpoints,
    Sidecar, TerminationMode,
};
pub use repository_port::{
    CertStatus, IssuedCertRecord, PrincipalRecord, RecordedScalingEvent, RevocationEpoch,
    ScalingAuditEvent, ScalingEventKind, ScalingEventSeq, StateRepositoryPort,
};
pub use scheduler_port::{
    Accepted, ActionInfo, ActionsView, Admitted, ApiRequestBody, ApiResponseBody, ApiService,
    BoxedConnection, BuildWaiting, ClientTls, Connection, ControllerConnections, ControllerDrain,
    ControllerEndpoints, ControllerReady, ControllerSpec, ControllerStores, CpuAdmissionSignal,
    DrainingWorker, EngineStore, ExecutingDemand, GateDecision, HeadroomHold, HeadroomTier,
    InstanceCordon, LeaderUnavailable, LearnedChange, LearnedHistory, Listening, ListingLimits,
    ObservedCapacity, PendingReason, QueuedActionView, QueuedDemand, ReplacementReason,
    RequestGate, RequestScope, RetirementSupport, RunningActionView, SchedulerPort,
    SchedulerSnapshot, SchedulerWorker, StoreAccess, StoreKind, WaitingCounts, WorkerAdmission,
    WorkerCacheStats, WorkerCpuAdmission, WorkerPlacement, WorkerRetirementApproval, WorkerSpec,
    WorkerState, WorkerStores, WorkerTls, full_body,
};
pub use schema::SchemaMismatch;
pub use scratch_port::{MountedScratchVolume, ScratchVolumePort};
pub use signer_port::{CertificateSignerPort, SignatureAlgorithm};
pub use stored_scaling::{StoredScalingKind, StoredScalingKindError};
pub use upload_store::{UPLOAD_SESSION_TTL, UploadAppend, UploadSessionStore};
