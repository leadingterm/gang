//! Native execution engine adapter implementing [`gang_spi::SchedulerPort`].
//!
//! Houses the controller actor shell, public REAPI v2 and internal worker gRPC services, listener
//! and handoff transport plumbing, and the worker action execution runtime.

mod acquisition;
mod actor;
mod any;
mod cache_frame;
mod cache_limit;
mod capacity_mismatch;
#[cfg(test)]
mod cas_fixture;
mod config;
mod controller;
#[cfg(test)]
mod emf;
mod engine;
mod gate;
mod handoff;
mod memory;
mod observer;
mod operation_log;
mod pending_gauges;
#[cfg(test)]
mod probe;
mod queue_metrics;
mod reapi_ac;
mod reapi_bytestream;
mod reapi_capabilities;
mod reapi_cas;
mod reapi_execution;
mod reapi_inline;
mod refusals;
mod retention;
mod serve;
#[cfg(all(test, target_os = "linux"))]
mod staging_space;
mod standing;
mod transport;
#[cfg(test)]
mod upload_handoff;
#[cfg(target_os = "linux")]
mod vfs_attempt;
#[cfg(target_os = "linux")]
mod vfs_broker;
#[cfg(any(target_os = "linux", test))]
mod vfs_capacity;
#[cfg(target_os = "linux")]
mod vfs_manifest;
#[cfg(target_os = "linux")]
mod vfs_message;
#[cfg(target_os = "linux")]
mod vfs_mounts;
#[cfg(target_os = "linux")]
mod vfs_probe;
#[cfg(target_os = "linux")]
mod vfs_remote;
#[cfg(target_os = "linux")]
mod vfs_retirement;
#[cfg(target_os = "linux")]
mod vfs_socket;
#[cfg(target_os = "linux")]
mod vfs_supervise;
mod worker;
mod worker_graveyard;
mod worker_retirement;
mod worker_runner;
mod worker_sampling;
mod worker_service;
mod worker_session;
mod worker_staging;
mod worker_tree;
mod worker_upload;

pub use actor::{
    ActorConfig, ClientMsg, CompletionPayload, ControlMsg, ControllerRuntime,
    DEFAULT_ASSIGN_INLINE_MAX, DEFAULT_SCHEDULER_BATCH, DEFAULT_SCHEDULER_QUEUE_DEPTH,
    DEFAULT_WORKER_OUTBOUND_DEPTH, ExecuteSpec, InlineActionPayload, OperationWatch,
    OperationWatchState, RegisteredWorker, Waiter, WorkerMsg, WorkerOutbound, map_kill_reason,
    select_inline_payload,
};
pub use config::{EngineConfig, EngineConfigError};
pub use controller::{
    ControllerClosed, ControllerExecuteError, ControllerHandle, ControllerRegisterError,
    LearnedSlot, spawn_controller,
};
pub use engine::{
    Engine, EngineControllerSpec, EngineError, EngineWorker, TlsSessionConnector, serve_cache,
};
pub use gang_spi::{ControllerStores, WorkerStores};
pub use memory::{MemoryProofError, prove_memory};
pub use reapi_ac::ActionCacheService;
pub use reapi_bytestream::{ByteStreamConfig, ByteStreamService};
pub use reapi_capabilities::{CapabilitiesConfig, CapabilitiesService};
pub use reapi_cas::{BlobPermit, CasConfig, CasService, InflightBlobBudget};
pub use reapi_execution::{ExecutionService, ExecutionServiceConfig, OperationsService};
pub use reapi_inline::Inliner;
#[cfg(any(target_os = "linux", test))]
pub use vfs_capacity::LeaseBudgetError;
#[cfg(target_os = "linux")]
pub use vfs_capacity::TaskBudgetError;
#[cfg(target_os = "linux")]
pub use vfs_retirement::StuckHelper;
#[cfg(target_os = "linux")]
pub use vfs_supervise::{VFS_SUPERVISOR_TASKS, enter_vfs_mounts, run_vfs_supervisor};
pub use worker::{DEFAULT_WORKER_MAX_MESSAGE_SIZE, Worker, WorkerError, WorkerRuntimeSpec};
pub use worker_graveyard::{GRAVEYARD_DIR, Graveyard, GraveyardError};
pub use worker_runner::{
    CPU_WEIGHT_FILE, CapturedOutput, DEFAULT_MAX_OUTPUT_BYTES, ExecutionTimestamps,
    ORPHAN_REAP_INTERVAL, READ_ONLY_TREES_FILE, REPORT_FILE, ReadOnlyBind, RunOutcome, RunSpec,
    RunnerError, SIDE_CHANNELS_DIR, SideChannelDir, SideChannelInputs, become_subreaper,
    build_action_environment, encode_read_only_trees, reap_orphaned_zombies, run_attempt,
    start_orphan_reaper,
};
pub use worker_sampling::{
    AttemptCgroupSample, AttemptRegistration, AttemptUsage, CpuHostSample, CpuPoolSample,
    GraveyardPending, KillTrigger, KillWaiter, MemoryPoolSample, SampleProbe, SamplingConfig,
    SamplingRegistry, SystemProbe, TrackedAttemptGuard, WorkerSampler, kill_channel,
    parse_cgroup_u64, parse_cpu_stat_usage, parse_memory_events_oom_kills, parse_proc_stat_cpu,
    read_cgroup_sample, read_cgroup_side_channel, read_memory_pool_sample,
};
pub use worker_service::{
    DEFAULT_REGISTRATION_TIMEOUT, DEFAULT_WORKER_KEEPALIVE_INTERVAL, LoadReport, WorkerGrpcService,
    WorkerServiceConfig, cache_stats_from_proto, worker_load,
};
pub use worker_session::{
    ConnectError, ConnectedChannel, SessionConfig, SessionConnector, SessionError, SessionEvent,
    SessionOutbound, SessionSendError, TelemetrySource, backoff_delay, cache_stats_to_proto,
    generate_worker_id, run_session,
};
pub use worker_staging::{
    BoundTree, DirectoryCache, RecentRoots, RemoteTreeSource, StageConfig, StagedAttempt,
    StagingError,
};
pub use worker_tree::{
    MAX_TREE_RESOLVE_BASE_LOOKUPS, MAX_TREE_RESOLVE_BASE_ROOTS, MAX_TREE_RESOLVE_DEPTH,
    TREE_RESOLVE_DEADLINE, WorkerTreeService, tree_resolve_limit,
};
pub use worker_upload::{
    CapturedOutput as UploadCapturedOutput, ExecutionTiming, UploadConfig, UploadError,
    UploadInput, UploadOutcome, upload_outputs,
};
