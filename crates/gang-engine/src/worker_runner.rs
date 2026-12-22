//! Worker action process runner, protected side-channel writer, kill escalation, and subreaper
//! (`§3.3`, `§3.4`, `§6.4`).
//!
//! Prepares `.side_channels/<attempt_id>/` (mode `0700`) with `cpu_weight` and `read_only_trees`,
//! spawns the worker entrypoint (`gang-exec`) in its own process group with [`Command::env_clear`],
//! builds the action environment in exact precedence order (`PWD`/`TMPDIR` defaults, client env,
//! enforced `GANG_*` platform properties + `GANG_SIDE_CHANNEL_FILE`), captures stdout/stderr
//! cleanly with bounded memory, enforces execution timeouts, attempt deadlines, and external kills
//! (`SIGTERM` -> `kill_grace` -> `cgroup.kill` / process-group `SIGKILL` / wrapper-PID fallback),
//! merges sampled usage with the final side-channel report, cleans up `.side_channels/<attempt_id>/`,
//! and returns [`RunOutcome`] ready to emit `WorkerMessage::Executed` before output upload.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::hash::BuildHasher;
use std::io::{self, Read};
#[cfg(target_os = "linux")]
use std::os::fd::BorrowedFd;
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
#[cfg(target_os = "linux")]
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::pin::pin;
use std::process::Stdio;
use std::time::Duration;

use gang_clock::{Clock, Timestamp};
use gang_os::ProcessGroup;
use gang_os::fs::{PRIVATE_FILE, ensure_private_dir, remove_dir_optional};
use gang_reapi::google::rpc as rpc_proto;
use gang_reapi::leadingterm::gang::worker::v1 as proto;
use gang_spi::ActionUsage;
use gang_spi::{
    ActionMemoryPool, ActionReport, CGROUP_POOL_FILE, CPU_COUNT_ENV, MAX_RO_BINDS, MEMORY_KB_ENV,
    NETWORK_ENV, OVERLAY_WORK_DIR, ReportedAction, SIDE_CHANNEL_FILE_ENV,
};
use gang_types::NonZeroDuration;
use gang_types::{AttemptId, CpuWeight, property};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt as _};
use tokio::process::{Child, Command};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use crate::worker_graveyard::{Graveyard, ScopeDrainError, ScopeRetirement};
use crate::worker_sampling::{
    AttemptCgroupSample, AttemptRegistration, AttemptUsage, KillTrigger, KillWaiter,
    SamplingRegistry, TrackedAttemptGuard, read_attempt_disk, read_cgroup_sample,
    read_cgroup_side_channel,
};

/// Subdirectory under `<work>` holding worker-written, action-unwritable side-channel directories.
pub const SIDE_CHANNELS_DIR: &str = ".side_channels";

/// Side-channel file carrying decimal [`CpuWeight::get`].
pub const CPU_WEIGHT_FILE: &str = "cpu_weight";

/// Side-channel file carrying `NUL`-delimited `(source, target)` pairs for read-only binds.
pub const READ_ONLY_TREES_FILE: &str = "read_only_trees";

/// Side-channel report file written by `gang exec` after sandbox exit.
pub const REPORT_FILE: &str = "report";

/// Default per-stream stdout/stderr in-memory capture threshold (256 `KiB`).
pub const DEFAULT_MAX_OUTPUT_BYTES: usize = 256 * 1024;

/// Interval between orphan-zombie scans by the worker subreaper.
pub const ORPHAN_REAP_INTERVAL: Duration = Duration::from_secs(5);

/// Brief grace given to `gang exec` to finish `leave(scope)` and write `report` after `cgroup.kill`.
const CGROUP_KILL_SETTLE_CAP: Duration = Duration::from_millis(500);

/// Maximum wait to drain remaining stdout/stderr bytes after the direct child has been reaped.
const POST_EXIT_PIPE_DRAIN_CAP: Duration = Duration::from_millis(250);

/// Maximum size accepted when reading `<side_channel_dir>/report`.
const MAX_REPORT_BYTES: u64 = 16 * 1024;

/// Reserved environment variables mapped from admitted `Assign.platform` keys.
const PLATFORM_ENV_MAPPING: [(&str, &str); 3] = [
    (NETWORK_ENV, property::NETWORK),
    (CPU_COUNT_ENV, property::CPU_COUNT),
    (MEMORY_KB_ENV, property::MEMORY_KB),
];

/// One read-only input tree entry written into `.side_channels/<attempt_id>/read_only_trees`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadOnlyBind {
    /// Absolute host path to the immutable cached tree directory.
    pub source: PathBuf,
    /// Relative target path strictly inside `<work>/<attempt_id>` (for example `work/external/sdk`).
    pub target: PathBuf,
}

/// Worker-provided inputs placed in `.side_channels/<attempt_id>/` before spawning `gang exec`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SideChannelInputs {
    /// Optional `cgroup` v2 `cpu.weight` for the action's scope (`1000`, `100`, or `20`).
    pub cpu_weight: Option<CpuWeight>,
    /// Immutable input trees to bind read-only inside the action directory (at most [`MAX_RO_BINDS`]).
    pub read_only_trees: Vec<ReadOnlyBind>,
}

/// Errors returned by [`SideChannelDir`], [`encode_read_only_trees`], and [`run_attempt`].
#[derive(Debug, thiserror::Error)]
pub enum RunnerError {
    /// More than [`MAX_RO_BINDS`] read-only trees were configured for one attempt.
    #[error("too many read-only trees: {count} exceeds maximum {max}")]
    TooManyReadOnlyTrees {
        /// Number of read-only trees supplied.
        count: usize,
        /// Maximum supported by `gang exec` and `gang-bwrap`.
        max: usize,
    },
    /// A read-only tree source or target path failed validation.
    #[error("invalid read-only tree ({}, {})", source_path.display(), target_path.display())]
    InvalidReadOnlyTree {
        /// Supplied host source path.
        source_path: PathBuf,
        /// Supplied relative target path.
        target_path: PathBuf,
    },
    /// The command working directory escaped `<work>/<attempt_id>/work` or was invalid.
    #[error("invalid working directory `{}`: {reason}", path.display())]
    InvalidWorkingDirectory {
        /// Supplied relative working directory.
        path: PathBuf,
        /// Why it was rejected.
        reason: &'static str,
    },
    /// A filesystem preparation or side-channel I/O operation failed.
    #[error(transparent)]
    Io(#[from] gang_os::PathIo),
    /// The wrapper could not establish the action limits.
    #[error("action limits setup failed: {cause}")]
    LimitsSetup {
        /// Diagnostic chain recorded by the wrapper.
        cause: String,
    },
    /// The wrapper could not read scope usage after the action returned.
    #[error("action scope usage read failed: {cause}")]
    UsageRead {
        /// Diagnostic chain recorded by the wrapper.
        cause: String,
    },
    /// The wrapper did not obtain an action result.
    #[error("action wrapper failed: {cause}")]
    Wrapper {
        /// Diagnostic chain recorded by the wrapper.
        cause: String,
    },
    /// The worker cannot prove that an action with a memory pool has stopped writing outputs.
    #[error("action did not publish a scope belonging to its worker pool")]
    UnverifiedScope,
    /// Tasks were still in the action's scope after `cgroup.kill` and the removal bound.
    #[error("action scope `{}` still populated after {timeout:?}", scope.display())]
    ScopeBusy {
        /// The scope the graveyard keeps reclaiming.
        scope: PathBuf,
        /// The removal bound that elapsed.
        timeout: Duration,
    },
    /// Spawning the action entrypoint failed.
    #[error("failed to spawn action entrypoint `{}`", entrypoint.display())]
    Spawn {
        /// Entrypoint executable path.
        entrypoint: PathBuf,
        /// Underlying OS spawn error.
        #[source]
        source: io::Error,
    },
    /// Waiting on the spawned action process failed.
    #[error("failed waiting for action entrypoint `{}`", entrypoint.display())]
    Wait {
        /// Entrypoint executable path.
        entrypoint: PathBuf,
        /// Underlying OS wait error.
        #[source]
        source: io::Error,
    },
    /// The mounted action's process group could not be confirmed gone before output collection.
    #[error("mounted action group is still retiring")]
    RetiringGroup,
}

/// Encodes `entries` into the exact `NUL`-delimited `<source>\0<target>\0` format parsed by
/// `gang-exec/src/side_channel.rs`.
///
/// # Errors
///
/// Returns [`RunnerError::TooManyReadOnlyTrees`] if `entries.len() > MAX_RO_BINDS`, or
/// [`RunnerError::InvalidReadOnlyTree`] if any source is not absolute / contains `..` / contains
/// `NUL`, or any target is not a clean relative path outside `.side_channels` and `.graveyard`.
pub fn encode_read_only_trees(entries: &[ReadOnlyBind]) -> Result<Vec<u8>, RunnerError> {
    if entries.len() > MAX_RO_BINDS {
        return Err(RunnerError::TooManyReadOnlyTrees {
            count: entries.len(),
            max: MAX_RO_BINDS,
        });
    }
    let mut encoded = Vec::new();
    for entry in entries {
        if !valid_bind_source(&entry.source) || !valid_bind_target(&entry.target) {
            return Err(RunnerError::InvalidReadOnlyTree {
                source_path: entry.source.clone(),
                target_path: entry.target.clone(),
            });
        }
        let source_bytes = entry.source.as_os_str().as_bytes();
        let target_bytes = entry.target.as_os_str().as_bytes();
        if source_bytes.is_empty()
            || target_bytes.is_empty()
            || source_bytes.contains(&0)
            || target_bytes.contains(&0)
        {
            return Err(RunnerError::InvalidReadOnlyTree {
                source_path: entry.source.clone(),
                target_path: entry.target.clone(),
            });
        }
        encoded.extend_from_slice(source_bytes);
        encoded.push(0);
        encoded.extend_from_slice(target_bytes);
        encoded.push(0);
    }
    Ok(encoded)
}

fn valid_bind_source(source: &Path) -> bool {
    source.is_absolute()
        && !source
            .components()
            .any(|component| matches!(component, Component::ParentDir))
}

fn valid_bind_target(target: &Path) -> bool {
    let mut components = target.components();
    let Some(Component::Normal(first)) = components.next() else {
        return false;
    };
    if first == SIDE_CHANNELS_DIR || first == ".graveyard" {
        return false;
    }
    components.all(|component| matches!(component, Component::Normal(_)))
}

/// RAII handle for `<work>/.side_channels/<attempt_id>/`.
///
/// Created with mode `0700` before spawning `gang exec` and automatically removed on completion
/// or drop so stale side-channel directories never accumulate.
#[derive(Debug)]
pub struct SideChannelDir {
    dir: PathBuf,
    cleaned: bool,
}

impl SideChannelDir {
    /// Creates `<canonical_work>/.side_channels/<attempt_id>/` (mode `0700`) and writes any
    /// configured `cpu_weight` and `read_only_trees` files (mode `0600`).
    ///
    /// # Errors
    ///
    /// Returns [`RunnerError`] if `inputs` are invalid or if creating or writing the side-channel
    /// directory fails.
    pub fn create(
        work_directory: &Path,
        attempt: &AttemptId,
        inputs: &SideChannelInputs,
    ) -> Result<Self, RunnerError> {
        let encoded_trees = if inputs.read_only_trees.is_empty() {
            None
        } else {
            Some(encode_read_only_trees(&inputs.read_only_trees)?)
        };
        let canonical_work = fs::canonicalize(work_directory).map_err(gang_os::PathIo::at(
            "canonicalize work directory",
            work_directory,
        ))?;
        let side_channels_root = canonical_work.join(SIDE_CHANNELS_DIR);
        let _ = ensure_private_dir(&side_channels_root)?;
        let dir = side_channels_root.join(attempt.as_str());
        let private = ensure_private_dir(&dir)?;
        let guard = Self {
            dir,
            cleaned: false,
        };
        for index in 0..inputs.read_only_trees.len() {
            let path = guard.dir.join(OVERLAY_WORK_DIR).join(index.to_string());
            fs::create_dir_all(&path)
                .map_err(gang_os::PathIo::at("create overlay work directory", &path))?;
        }
        if let Some(weight) = inputs.cpu_weight {
            private.write_atomic(
                CPU_WEIGHT_FILE,
                weight.get().to_string().as_bytes(),
                PRIVATE_FILE,
            )?;
        }
        if let Some(bytes) = encoded_trees {
            private.write_atomic(READ_ONLY_TREES_FILE, &bytes, PRIVATE_FILE)?;
        }
        Ok(guard)
    }

    /// Returns the canonical path to `<work>/.side_channels/<attempt_id>`.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Returns the canonical path passed in `GANG_SIDE_CHANNEL_FILE`
    /// (`<work>/.side_channels/<attempt_id>/report`).
    #[must_use]
    pub fn report_path(&self) -> PathBuf {
        self.dir.join(REPORT_FILE)
    }

    fn write_cgroup_pool(&self, pool: &Path) -> Result<(), RunnerError> {
        ensure_private_dir(&self.dir)?.write_atomic(
            CGROUP_POOL_FILE,
            pool.as_os_str().as_bytes(),
            PRIVATE_FILE,
        )?;
        Ok(())
    }

    /// Reads the validated absolute `cgroup` path from `report.cgroup`, if present.
    #[must_use]
    pub fn read_cgroup_path(&self) -> Option<PathBuf> {
        read_cgroup_side_channel(&self.dir)
    }

    /// Reads the final outcome written by `gang exec`.
    ///
    /// # Errors
    ///
    /// Returns an infrastructure I/O error if the report is missing, oversized or invalid.
    pub fn read_report(&self) -> Result<ActionReport, RunnerError> {
        let path = self.report_path();
        let read_error = |source| gang_os::PathIo::new("read action report", &path, source);
        let file = fs::File::open(&path).map_err(read_error)?;
        let mut bytes = Vec::new();
        Read::take(file, MAX_REPORT_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(read_error)?;
        if u64::try_from(bytes.len()).is_ok_and(|len| len > MAX_REPORT_BYTES) {
            return Err(read_error(io::Error::new(
                io::ErrorKind::InvalidData,
                "action report exceeds its size bound",
            ))
            .into());
        }
        Ok(ActionReport::decode(&bytes)
            .map_err(|error| read_error(io::Error::new(io::ErrorKind::InvalidData, error)))?)
    }

    /// Explicitly removes `<work>/.side_channels/<attempt_id>/`.
    ///
    /// # Errors
    ///
    /// Returns [`RunnerError::Io`] if directory removal fails for a reason other than absence.
    pub fn cleanup(mut self) -> Result<(), RunnerError> {
        self.cleaned = true;
        remove_dir_optional(&self.dir)?;
        Ok(())
    }
}

impl Drop for SideChannelDir {
    fn drop(&mut self) {
        if !self.cleaned {
            self.cleaned = true;
            if let Err(error) = remove_dir_optional(&self.dir) {
                tracing::warn!(
                    dir = %self.dir.display(),
                    error = %gang_types::error_chain(&error),
                    "failed to remove attempt side-channel directory on drop"
                );
            }
        }
    }
}

/// Builds the complete clean action environment in exact `§6.4` precedence order:
///
/// 1. Defaults `PWD` = canonical working directory and `TMPDIR` = canonical `<attempt>/tmp`.
/// 2. Client `Command.environment_variables` (may override `PWD`/`TMPDIR`; preserves non-reserved
///    `GANG_*` variables).
/// 3. Reserved `GANG_*` variables from the admitted `platform` (`GANG_NETWORK`, `GANG_CPU_COUNT`,
///    `GANG_MEMORY_KB` — removing any that are absent or empty) and `GANG_SIDE_CHANNEL_FILE`, which
///    always win.
///
/// `cpu_weight` is intentionally excluded from the environment so action cache keys remain
/// unchanged.
#[must_use]
pub fn build_action_environment<S: BuildHasher>(
    working_directory: &Path,
    tmp_directory: &Path,
    client_environment: &[(OsString, OsString)],
    platform: &HashMap<String, String, S>,
    side_channel_report: &Path,
) -> Vec<(OsString, OsString)> {
    let mut env = BTreeMap::<OsString, OsString>::new();
    env.insert(
        OsString::from("PWD"),
        working_directory.as_os_str().to_os_string(),
    );
    env.insert(
        OsString::from("TMPDIR"),
        tmp_directory.as_os_str().to_os_string(),
    );
    for (key, value) in client_environment {
        env.insert(key.clone(), value.clone());
    }
    for (env_key, platform_key) in PLATFORM_ENV_MAPPING {
        let key = OsStr::new(env_key);
        match platform.get(platform_key).filter(|value| !value.is_empty()) {
            Some(value) => {
                env.insert(key.to_os_string(), OsString::from(value));
            }
            None => {
                env.remove(key);
            }
        }
    }
    env.insert(
        OsString::from(SIDE_CHANNEL_FILE_ENV),
        side_channel_report.as_os_str().to_os_string(),
    );
    env.into_iter().collect()
}

impl From<ScopeDrainError> for RunnerError {
    fn from(error: ScopeDrainError) -> Self {
        match error {
            ScopeDrainError::Reclaim(error) => Self::Io(error),
            ScopeDrainError::Busy { scope, timeout } => Self::ScopeBusy { scope, timeout },
        }
    }
}

/// Complete stdout or stderr captured in memory or in an attempt-owned spool file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CapturedOutput {
    /// Complete output bytes retained within the in-memory threshold.
    Bytes(Vec<u8>),
    /// Attempt-owned file containing the complete stream after spilling from memory.
    File(PathBuf),
}

impl Default for CapturedOutput {
    fn default() -> Self {
        Self::Bytes(Vec::new())
    }
}

/// Wall-clock start and finish timestamps for one execution attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionTimestamps {
    /// Wall-clock time when the action entrypoint was spawned.
    pub started: Timestamp,
    /// Wall-clock time when all action processes had exited.
    pub finished: Timestamp,
}

/// Complete outcome of executing one attempt, ready to send `WorkerMessage::Executed` before
/// output upload starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOutcome {
    /// Reported action exit code (`128 + signal`), or zero when a classified kill prevented it.
    pub exit_code: i32,
    /// Captured standard output.
    pub stdout: CapturedOutput,
    /// Captured standard error.
    pub stderr: CapturedOutput,
    /// Measured resource usage merged from live sampling and the final side-channel report.
    pub usage: AttemptUsage,
    /// Final action scope measurement from the wrapper, already merged into `usage`.
    sandbox_usage: Option<ActionUsage>,
    /// Kill classification when terminated by timeout, deadline, cancellation, pressure, limit,
    /// or `OOM`.
    pub kill: Option<proto::KillReason>,
    /// Wall-clock start timestamp.
    pub started: Timestamp,
    /// Wall-clock finish timestamp.
    pub finished: Timestamp,
}

impl RunOutcome {
    /// Returns the execution start and finish timestamps.
    #[must_use]
    pub const fn timestamps(&self) -> ExecutionTimestamps {
        ExecutionTimestamps {
            started: self.started,
            finished: self.finished,
        }
    }

    /// The usage the action result reports when the sandbox reported its scope's usage. Its peak
    /// is [`Self::usage`]'s, the one the `Executed` report carries, so the client and the
    /// scheduler see a single measurement.
    #[must_use]
    pub fn action_usage(&self) -> Option<ActionUsage> {
        self.sandbox_usage.map(|reported| ActionUsage {
            peak_memory: self.usage.peak_memory_bytes.map(gang_types::Bytes::new),
            ..reported
        })
    }

    /// Builds the `worker.v1::Executed` protobuf frame for `attempt`.
    #[must_use]
    pub fn to_executed_proto(&self, attempt: &AttemptId) -> proto::Executed {
        let kill = self.kill.map(|reason| proto::Kill {
            attempt: attempt.as_str().to_owned(),
            reason: kill_reason_i32(reason),
        });
        let status = self.kill.map(kill_reason_status);
        proto::Executed {
            attempt: attempt.as_str().to_owned(),
            usage: Some(self.usage.to_proto()),
            kill,
            status,
            exit_code: self.exit_code,
            started: Some(timestamp_to_proto(self.started)),
            finished: Some(timestamp_to_proto(self.finished)),
        }
    }
}

/// Specification for executing a single staged attempt via [`run_attempt`].
#[derive(Debug, Clone)]
pub struct RunSpec {
    /// Validated attempt identifier (`<work>/<attempt>`).
    pub attempt: AttemptId,
    /// Absolute path to the worker entrypoint (`gang-exec`).
    pub entrypoint: PathBuf,
    /// Action command and arguments passed after `entrypoint`.
    pub argv: Vec<OsString>,
    /// Worker work root (`<work>`).
    pub work_directory: PathBuf,
    /// Relative command working directory inside `<work>/<attempt>/work` (empty for `work` itself).
    pub working_directory: PathBuf,
    /// Client `Command.environment_variables`.
    pub environment: Vec<(OsString, OsString)>,
    /// All declared output paths relative to the working directory.
    pub output_paths: Vec<PathBuf>,
    /// Authoritative admitted platform properties from `Assign.platform`.
    pub platform: HashMap<String, String>,
    /// Worker-provided side-channel inputs (`cpu_weight` and `read_only_trees`).
    pub side_channel: SideChannelInputs,
    /// Reserved memory in bytes for soft-ceiling and pressure-victim ranking.
    pub reserved_memory_bytes: u64,
    /// Reserved CPU in millicores used as the initial live reporting threshold.
    pub reserved_cpu_millicores: u64,
    /// Whether the scheduler protects this CPU reservation from reclamation.
    pub guaranteed: bool,
    /// REAPI priority at dispatch, if the controller provides it.
    pub priority: Option<i32>,
    /// Reserved disk in bytes for soft-ceiling and pressure-victim ranking.
    pub reserved_disk_bytes: u64,
    /// Action execution timeout starting when the process spawns.
    pub timeout: Option<Duration>,
    /// Absolute wall-clock attempt deadline from `Assign.attempt_deadline`.
    pub attempt_deadline: Option<Timestamp>,
    /// Grace period between `SIGTERM` and forced `cgroup.kill` / `SIGKILL` escalation.
    pub kill_grace: NonZeroDuration,
    /// Maximum stdout/stderr bytes retained per stream in memory before spilling to a file.
    pub max_output_bytes: usize,
}

impl RunSpec {
    fn registration(
        &self,
        attempt_dir: &Path,
        side_channel_dir: &Path,
        kill: KillTrigger,
    ) -> AttemptRegistration {
        AttemptRegistration {
            attempt: self.attempt.clone(),
            attempt_dir: attempt_dir.to_path_buf(),
            side_channel_dir: side_channel_dir.to_path_buf(),
            reserved_memory_bytes: self.reserved_memory_bytes,
            reserved_cpu_millicores: self.reserved_cpu_millicores,
            guaranteed: self.guaranteed,
            priority: self.priority,
            reserved_disk_bytes: self.reserved_disk_bytes,
            kill,
        }
    }
}

/// Executes one staged action attempt under `spec`, returning [`RunOutcome`] once the process and
/// its process group have exited and final usage has been collected.
///
/// Always cleans up `.side_channels/<attempt_id>/` and unregisters from `sampler` on completion or
/// early cancellation/drop. When given a graveyard and action pool, hands off any remaining
/// cgroup after the wrapper exits, even on supervision failure or cancellation. An attempt
/// eligible for output upload must have a verified scope that has been removed or is absent.
///
/// # Errors
///
/// Returns [`RunnerError`] if working-directory validation, side-channel creation, process spawn,
/// process wait, limits setup or sampling, or action scope verification or reclaim fails.
pub async fn run_attempt<K: Clock>(
    spec: &RunSpec,
    clock: &K,
    sampler: Option<&SamplingRegistry>,
    kill_waiter: KillWaiter,
    kill_trigger: KillTrigger,
    cgroup_cleanup: Option<(&Graveyard, &ActionMemoryPool)>,
) -> Result<RunOutcome, RunnerError> {
    run_attempt_inner(
        spec,
        clock,
        sampler,
        kill_waiter,
        kill_trigger,
        None,
        cgroup_cleanup,
    )
    .await
}

#[cfg(target_os = "linux")]
pub(crate) struct MountedLaunch<'a> {
    pub(crate) supervisor: BorrowedFd<'a>,
    pub(crate) admission: crate::vfs_broker::AttemptLeases,
}

#[cfg(target_os = "linux")]
pub(crate) async fn run_attempt_in_mount<K: Clock>(
    spec: &RunSpec,
    clock: &K,
    sampler: Option<&SamplingRegistry>,
    kill_waiter: KillWaiter,
    kill_trigger: KillTrigger,
    launch: MountedLaunch<'_>,
    cgroup_cleanup: Option<(&Graveyard, &ActionMemoryPool)>,
) -> Result<RunOutcome, RunnerError> {
    let supervisor =
        launch
            .supervisor
            .try_clone_to_owned()
            .map_err(|source| RunnerError::Spawn {
                entrypoint: spec.entrypoint.clone(),
                source,
            })?;
    run_attempt_inner(
        spec,
        clock,
        sampler,
        kill_waiter,
        kill_trigger,
        Some((supervisor, launch.admission)),
        cgroup_cleanup,
    )
    .await
}

#[cfg(target_os = "linux")]
type MountSupervisor = Option<OwnedFd>;
#[cfg(not(target_os = "linux"))]
type MountSupervisor = Option<()>;

#[cfg(target_os = "linux")]
type OwnedMount = Option<(OwnedFd, crate::vfs_broker::AttemptLeases)>;
#[cfg(not(target_os = "linux"))]
type OwnedMount = Option<()>;

#[cfg(target_os = "linux")]
type AttemptAdmission = crate::vfs_broker::AttemptLeases;
#[cfg(not(target_os = "linux"))]
type AttemptAdmission = ();

async fn run_attempt_inner<K: Clock>(
    spec: &RunSpec,
    clock: &K,
    sampler: Option<&SamplingRegistry>,
    kill_waiter: KillWaiter,
    kill_trigger: KillTrigger,
    mount: OwnedMount,
    cgroup_cleanup: Option<(&Graveyard, &ActionMemoryPool)>,
) -> Result<RunOutcome, RunnerError> {
    let dirs = prepare_attempt_dirs(
        &spec.work_directory,
        &spec.attempt,
        &spec.working_directory,
        mount.is_some(),
    )?;
    #[cfg(target_os = "linux")]
    let (supervisor, admission) = mount.unzip();
    #[cfg(not(target_os = "linux"))]
    let supervisor = mount;
    let (mut command, side_channel) = wrapper_command(
        spec,
        &dirs,
        cgroup_cleanup.map(|(_, pool)| pool),
        supervisor,
    )?;
    let tracked = sampler.map(|registry| {
        registry.register(spec.registration(
            &dirs.attempt_dir,
            side_channel.dir(),
            kill_trigger.clone(),
        ))
    });

    let started = clock.wall();
    let child = command.spawn().map_err(|source| RunnerError::Spawn {
        entrypoint: spec.entrypoint.clone(),
        source,
    })?;
    let mut guard = WrapperGuard::new();
    let wrapper = guard.live.insert(LiveWrapper {
        #[cfg(target_os = "linux")]
        admission: WrapperAdmission::new(admission, child.id()),
        #[cfg(not(target_os = "linux"))]
        admission: WrapperAdmission { lease: None },
        handoff: ScopeHandoff::for_child(child.id(), cgroup_cleanup),
        group: ProcessGroup::of(&child),
        child,
        side_channel,
    });
    if let (Some(registry), Some(pid)) = (sampler, wrapper.child.id()) {
        registry.set_pgid(&spec.attempt, pid);
    }
    let pipes = WrapperPipes::capture(&mut wrapper.child, spec.max_output_bytes, &dirs.attempt_dir);

    let kill_reason = match supervise_child(wrapper, spec, started, clock, &kill_waiter).await {
        Ok(outcome) => outcome,
        Err(error) => {
            let already_reaped = matches!(&error, RunnerError::Wait { source, .. }
                if source.raw_os_error() == Some(rustix::io::Errno::CHILD.raw_os_error()));
            let detached = wrapper.admission.pending();
            if let Some(handoff) = guard.handoff_aborted(already_reaped)
                && !detached
            {
                let _ = handoff.await;
            }
            return Err(error);
        }
    };

    let finished = clock.wall();
    let output = finish_wrapper(wrapper, clock, sampler, spec, pipes).await?;
    let report = wrapper.side_channel.read_report();
    let sandbox_usage = report.as_ref().ok().and_then(|report| report.usage);
    let (mut usage, kill) = collect_final_usage(output.cgroup, sandbox_usage, tracked, kill_reason);
    let exit_code = reported_exit_code(report, kill)?;
    if kill.is_none() {
        match output.cgroup_drain {
            Some(drain) => drain?,
            None if cgroup_cleanup.is_some() => return Err(RunnerError::UnverifiedScope),
            None => {}
        }
    }
    if let Ok(Some(bytes)) =
        tokio::task::spawn_blocking(move || read_attempt_disk(&dirs.attempt_dir)).await
    {
        usage.record_disk(bytes);
    }
    Ok(RunOutcome {
        exit_code,
        stdout: output.stdout?,
        stderr: output.stderr?,
        usage,
        sandbox_usage,
        kill,
        started,
        finished,
    })
}

struct WrapperPipes {
    stdout: Option<PipeTask>,
    stderr: Option<PipeTask>,
}

impl WrapperPipes {
    fn capture(child: &mut Child, limit: usize, attempt_dir: &Path) -> Self {
        Self {
            stdout: capture_pipe(child.stdout.take(), limit, attempt_dir.join("stdout")),
            stderr: capture_pipe(child.stderr.take(), limit, attempt_dir.join("stderr")),
        }
    }
}

struct WrapperOutput {
    stdout: Result<CapturedOutput, RunnerError>,
    stderr: Result<CapturedOutput, RunnerError>,
    cgroup: Option<AttemptCgroupSample>,
    cgroup_drain: Option<Result<(), ScopeDrainError>>,
}

fn capture_pipe<R: AsyncRead + Unpin + Send + 'static>(
    pipe: Option<R>,
    limit: usize,
    output: PathBuf,
) -> Option<PipeTask> {
    pipe.map(|pipe| PipeTask(tokio::spawn(drain_bounded(pipe, limit, output))))
}

async fn finish_wrapper<K: Clock>(
    wrapper: &mut LiveWrapper<'_>,
    clock: &K,
    sampler: Option<&SamplingRegistry>,
    spec: &RunSpec,
    pipes: WrapperPipes,
) -> Result<WrapperOutput, RunnerError> {
    if let Some(group) = wrapper.group.take() {
        // Leader is already reaped by `child.wait()`; disarm before PID/PGID can be reused.
        group.disarm();
    }

    let reported_scope = wrapper.side_channel.read_cgroup_path();
    let retirement = wrapper
        .handoff
        .take()
        .and_then(|handoff| handoff.begin(reported_scope.as_deref()));

    let cgroup = final_cgroup_sample(reported_scope.as_deref(), sampler, &spec.attempt);
    let drain = async {
        match retirement {
            Some(retirement) => Some(retirement.finish(clock).await),
            None => None,
        }
    };
    let (cgroup_drain, stdout, stderr) = collect_after_drain(drain, pipes, clock).await;
    #[cfg(target_os = "linux")]
    if !wrapper.admission.finish().await {
        return Err(RunnerError::RetiringGroup);
    }
    Ok(WrapperOutput {
        stdout,
        stderr,
        cgroup,
        cgroup_drain,
    })
}

/// Waits for the action's scope to drain, then collects both pipes.
///
/// A task that survived the wrapper holds the pipes open until it exits, so they reach EOF only
/// once the scope has drained, which may take longer than the pipe's EOF cap. Collecting them
/// first would charge that wait to the cap and fail an action that succeeded.
async fn collect_after_drain<K: Clock>(
    drain: impl Future<Output = Option<Result<(), ScopeDrainError>>>,
    pipes: WrapperPipes,
    clock: &K,
) -> (
    Option<Result<(), ScopeDrainError>>,
    Result<CapturedOutput, RunnerError>,
    Result<CapturedOutput, RunnerError>,
) {
    let drain = drain.await;
    let (stdout, stderr) = tokio::join!(
        collect_pipe(pipes.stdout, clock),
        collect_pipe(pipes.stderr, clock)
    );
    (drain, stdout, stderr)
}

fn reported_exit_code(
    report: Result<ActionReport, RunnerError>,
    kill: Option<proto::KillReason>,
) -> Result<i32, RunnerError> {
    match report.map(|report| report.outcome) {
        Ok(ReportedAction::ActionExited { code }) => Ok(i32::from(code)),
        _ if kill.is_some() => Ok(0),
        Ok(ReportedAction::LimitsSetupFailed { cause }) => Err(RunnerError::LimitsSetup { cause }),
        Ok(ReportedAction::UsageReadFailed { cause }) => Err(RunnerError::UsageRead { cause }),
        Ok(ReportedAction::WrapperFailed { cause }) => Err(RunnerError::Wrapper { cause }),
        Err(error) => Err(error),
    }
}

fn wrapper_command(
    spec: &RunSpec,
    dirs: &AttemptDirs,
    pool: Option<&ActionMemoryPool>,
    supervisor: MountSupervisor,
) -> Result<(Command, SideChannelDir), RunnerError> {
    let side_channel = SideChannelDir::create(&dirs.work_root, &spec.attempt, &spec.side_channel)?;
    if let Some(pool) = pool {
        side_channel.write_cgroup_pool(&pool.cgroup)?;
    }
    if supervisor.is_none() {
        publish_ephemeral_dir(
            &dirs.attempt_dir,
            &spec.working_directory,
            &spec.environment,
            &spec.output_paths,
            &spec.side_channel.read_only_trees,
            side_channel.dir(),
        );
    }
    let env = build_action_environment(
        &dirs.working_dir,
        &dirs.tmp_dir,
        &spec.environment,
        &spec.platform,
        &side_channel.report_path(),
    );
    Ok((
        build_attempt_command(spec, dirs, env, supervisor),
        side_channel,
    ))
}

struct LiveWrapper<'a> {
    admission: WrapperAdmission,
    child: Child,
    group: Option<ProcessGroup>,
    side_channel: SideChannelDir,
    handoff: Option<ScopeHandoff<'a>>,
}

struct WrapperAdmission {
    lease: Option<AttemptAdmission>,
    #[cfg(target_os = "linux")]
    group: Option<rustix::process::Pid>,
}

impl WrapperAdmission {
    #[cfg(target_os = "linux")]
    fn new(lease: Option<AttemptAdmission>, leader: Option<u32>) -> Self {
        let group = leader
            .and_then(|id| i32::try_from(id).ok())
            .and_then(rustix::process::Pid::from_raw);
        Self { lease, group }
    }

    fn pending(&self) -> bool {
        self.lease.is_some()
    }

    #[cfg(target_os = "linux")]
    async fn finish(&mut self) -> bool {
        let Some(admission) = self.lease.as_ref() else {
            return true;
        };
        let clock = admission.clock();
        let poll = admission.reap_poll();
        let grace = admission.reap_grace();
        let group = self.group;
        if Clock::timeout(
            &clock.as_ref(),
            grace,
            wait_wrapper_group(group, clock.as_ref(), poll),
        )
        .await
        .is_ok()
        {
            drop(self.lease.take());
            return true;
        }
        if let Some(admission) = self.lease.take() {
            drop(
                admission.detach_helper(crate::StuckHelper::Wrapper, async move {
                    wait_wrapper_group(group, clock.as_ref(), poll).await;
                }),
            );
        }
        false
    }
}

#[cfg(target_os = "linux")]
async fn wait_wrapper_group(
    group: Option<rustix::process::Pid>,
    clock: &dyn Clock,
    poll: Duration,
) {
    let Some(group) = group else {
        return std::future::pending().await;
    };
    while rustix::process::test_kill_process_group(group) != Err(rustix::io::Errno::SRCH) {
        clock.sleep(poll).await;
    }
}

struct WrapperGuard<'a> {
    live: Option<LiveWrapper<'a>>,
    runtime: Handle,
}

impl WrapperGuard<'_> {
    fn new() -> Self {
        Self {
            live: None,
            runtime: Handle::current(),
        }
    }

    fn handoff_aborted(&mut self, already_reaped: bool) -> Option<JoinHandle<()>> {
        let LiveWrapper {
            admission,
            mut child,
            group,
            side_channel,
            handoff,
        } = self.live.take()?;
        if child.id().is_some() && !already_reaped {
            drop(group);
            kill_wrapper(&mut child);
        } else if let Some(group) = group {
            group.disarm();
        }
        if (already_reaped || child.id().is_none()) && !admission.pending() {
            drop(
                handoff
                    .and_then(|handoff| handoff.begin(side_channel.read_cgroup_path().as_deref())),
            );
            return None;
        }
        let handoff = handoff.map(|handoff| {
            (
                handoff.graveyard.clone(),
                handoff.pool.clone(),
                handoff.creator,
            )
        });
        #[cfg(target_os = "linux")]
        if let Some(lease) = admission.lease {
            let clock = lease.clock();
            let poll = lease.reap_poll();
            return Some(
                lease.detach_helper(crate::StuckHelper::Wrapper, async move {
                    let confirmed = already_reaped
                        || crate::vfs_retirement::wait_child_exit(&mut child)
                            .await
                            .is_ok();
                    retire_aborted_scope(handoff.as_ref(), &side_channel);
                    if !confirmed {
                        crate::vfs_retirement::reap_child(&mut child, clock.as_ref(), poll).await;
                    }
                    wait_wrapper_group(admission.group, clock.as_ref(), poll).await;
                }),
            );
        }
        Some(self.runtime.spawn(async move {
            if !already_reaped && let Err(error) = child.wait().await
                && error.raw_os_error() != Some(rustix::io::Errno::CHILD.raw_os_error()) {
                tracing::warn!(%error, "cannot confirm aborted wrapper exit; reclaiming its published scope");
            }
            retire_aborted_scope(handoff.as_ref(), &side_channel);
        }))
    }
}

fn retire_aborted_scope(
    handoff: Option<&(Graveyard, ActionMemoryPool, u32)>,
    side_channel: &SideChannelDir,
) {
    if let Some((graveyard, pool, creator)) = handoff {
        let handoff = ScopeHandoff {
            graveyard,
            pool,
            creator: *creator,
        };
        drop(handoff.begin(side_channel.read_cgroup_path().as_deref()));
    }
}

impl Drop for WrapperGuard<'_> {
    fn drop(&mut self) {
        drop(self.handoff_aborted(false));
    }
}

struct ScopeHandoff<'a> {
    graveyard: &'a Graveyard,
    pool: &'a ActionMemoryPool,
    creator: u32,
}

impl<'a> ScopeHandoff<'a> {
    fn for_child(
        creator: Option<u32>,
        cleanup: Option<(&'a Graveyard, &'a ActionMemoryPool)>,
    ) -> Option<Self> {
        let (graveyard, pool) = cleanup?;
        Some(Self {
            graveyard,
            pool,
            creator: creator?,
        })
    }

    fn owns(&self, scope: &Path) -> bool {
        if !scope_belongs_to(scope, self.creator) {
            tracing::warn!(cgroup = %scope.display(), wrapper_pid = self.creator, "skip action scope reclaim: unexpected creator");
            return false;
        }
        if scope.parent() != Some(self.pool.cgroup.as_path()) {
            tracing::warn!(cgroup = %scope.display(), pool = %self.pool.cgroup.display(), "skip action scope reclaim: unexpected parent");
            return false;
        }
        true
    }

    fn begin(&self, scope: Option<&Path>) -> Option<ScopeRetirement<'a>> {
        let scope = scope.filter(|scope| self.owns(scope))?;
        Some(
            self.graveyard
                .begin_cgroup_retirement(self.pool, scope.to_owned()),
        )
    }
}

fn scope_belongs_to(scope: &Path, creator: u32) -> bool {
    let Some(name) = scope.file_name().and_then(OsStr::to_str) else {
        return false;
    };
    let mut parts = name.split('-');
    let (Some(pid), Some(start), Some(serial), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    [pid, start, serial]
        .into_iter()
        .all(|part| part.bytes().all(|byte| byte.is_ascii_digit()))
        && pid.parse() == Ok(creator)
        && start.parse::<u64>().is_ok()
        && serial.parse::<u64>().is_ok()
}

fn build_attempt_command(
    spec: &RunSpec,
    dirs: &AttemptDirs,
    env: Vec<(OsString, OsString)>,
    supervisor: MountSupervisor,
) -> Command {
    let mut command = Command::new(&spec.entrypoint);
    #[cfg(target_os = "linux")]
    if let Some(supervisor) = supervisor {
        gang_os::restrict_inherited_fds(command.as_std_mut());
        command.as_std_mut().arg0("gang-vfs-enter");
        command
            .arg(std::process::id().to_string())
            .arg(&spec.entrypoint)
            .arg(&dirs.working_dir)
            .current_dir(&dirs.tmp_dir)
            .stdin(Stdio::from(supervisor));
    } else {
        command.current_dir(&dirs.working_dir).stdin(Stdio::null());
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = supervisor;
        command.current_dir(&dirs.working_dir).stdin(Stdio::null());
    }
    command
        .args(&spec.argv)
        .env_clear()
        .envs(env)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .process_group(0);

    command
}

fn final_cgroup_sample(
    reported_scope: Option<&Path>,
    sampler: Option<&SamplingRegistry>,
    attempt: &AttemptId,
) -> Option<AttemptCgroupSample> {
    let sampled_scope = if reported_scope.is_none() {
        sampler.and_then(|registry| registry.cgroup_path(attempt))
    } else {
        None
    };
    reported_scope
        .or(sampled_scope.as_deref())
        .map(read_cgroup_sample)
}

fn collect_final_usage(
    final_cgroup_sample: Option<AttemptCgroupSample>,
    action_usage: Option<ActionUsage>,
    tracked: Option<TrackedAttemptGuard>,
    mut kill_reason: Option<proto::KillReason>,
) -> (AttemptUsage, Option<proto::KillReason>) {
    let mut usage = tracked.map_or_else(AttemptUsage::default, TrackedAttemptGuard::finish);
    if let Some(sample) = final_cgroup_sample
        && sample.observed()
    {
        if let Some(current) = sample
            .working_set_memory_bytes
            .or(sample.current_memory_bytes)
            .filter(|value| *value > 0)
        {
            usage.record_working_set(current);
        }
        if let Some(peak) = sample.peak_memory_bytes {
            usage.record_memory(peak);
        }
        if let Some(cpu_time) = sample.cpu_time {
            usage.record_cpu_time(cpu_time);
        }
        usage.record_pressure(&sample);
        usage.record_oom_kills(sample.oom_kills);
    }
    if let Some(action_usage) = action_usage {
        if let Some(peak) = action_usage.peak_memory {
            usage.record_memory(peak.get());
        }
        usage.record_cpu_time(action_usage.cpu_time);
        if let Some(oom_kills) = action_usage.oom_kills {
            usage.record_oom_kills(oom_kills);
        }
    }
    if usage.oom_kills > 0 && kill_reason.is_none() {
        kill_reason = Some(proto::KillReason::Memory);
    }
    (usage, kill_reason)
}

#[allow(deprecated)]
pub(crate) fn declared_output_paths(
    command: &gang_reapi::build::bazel::remote::execution::v2::Command,
) -> Vec<PathBuf> {
    command
        .output_paths
        .iter()
        .chain(&command.output_files)
        .chain(&command.output_directories)
        .map(PathBuf::from)
        .collect()
}

fn publish_ephemeral_dir(
    action: &Path,
    cwd: &Path,
    environment: &[(OsString, OsString)],
    outputs: &[PathBuf],
    binds: &[ReadOnlyBind],
    channel: &Path,
) {
    let Some((_, value)) = environment
        .iter()
        .rev()
        .find(|(name, _)| name == "TEST_TMPDIR")
    else {
        return;
    };
    let scratch = Path::new(value);
    if scratch.as_os_str().is_empty()
        || scratch.as_os_str().as_bytes().contains(&0)
        || scratch
            .components()
            .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
    {
        return;
    }
    let mut target = PathBuf::from("work");
    for component in cwd.components().chain(scratch.components()) {
        if let Component::Normal(part) = component {
            if part == SIDE_CHANNELS_DIR || part == ".graveyard" {
                return;
            }
            target.push(part);
        }
    }
    let mut base = PathBuf::from("work");
    for component in cwd.components() {
        if let Component::Normal(part) = component {
            base.push(part);
        }
    }
    if target == base || target.as_os_str().as_bytes().len() >= 64 * 1024 {
        return;
    }
    for output in outputs {
        if output
            .components()
            .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
        {
            return;
        }
        let mut path = base.clone();
        for part in output.components() {
            if let Component::Normal(part) = part {
                path.push(part);
            }
        }
        if path.starts_with(&target) || target.starts_with(&path) {
            return;
        }
    }
    if binds
        .iter()
        .any(|bind| bind.target.starts_with(&target) || target.starts_with(&bind.target))
    {
        return;
    }
    let Ok(directory) = open_scratch_directory(action, &target) else {
        return;
    };
    let Ok(entries) = rustix::fs::Dir::read_from(&directory) else {
        return;
    };
    for entry in entries {
        let Ok(entry) = entry else { return };
        if !matches!(entry.file_name().to_bytes(), b"." | b"..") {
            return;
        }
    }
    let Ok(private) = ensure_private_dir(channel) else {
        return;
    };
    let mut bytes = target.as_os_str().as_bytes().to_vec();
    bytes.push(0);
    let _ = private.write_atomic("ephemeral_dirs", &bytes, PRIVATE_FILE);
}

fn open_scratch_directory(action: &Path, target: &Path) -> io::Result<OwnedFd> {
    let flags = rustix::fs::OFlags::RDONLY
        | rustix::fs::OFlags::DIRECTORY
        | rustix::fs::OFlags::NOFOLLOW
        | rustix::fs::OFlags::CLOEXEC;
    let mut directory = rustix::fs::open(action, flags, rustix::fs::Mode::empty())?;
    for component in target.components() {
        let Component::Normal(name) = component else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid scratch directory",
            ));
        };
        match rustix::fs::mkdirat(&directory, name, gang_os::fs::PRIVATE_DIR) {
            Ok(()) | Err(rustix::io::Errno::EXIST) => {}
            Err(error) => return Err(error.into()),
        }
        directory = rustix::fs::openat(&directory, name, flags, rustix::fs::Mode::empty())?;
    }
    Ok(directory)
}

/// Canonicalized directories for one staged attempt (`<work>/<attempt>/{tmp,work/<cwd>}`).
struct AttemptDirs {
    work_root: PathBuf,
    attempt_dir: PathBuf,
    tmp_dir: PathBuf,
    working_dir: PathBuf,
}

fn prepare_attempt_dirs(
    work_directory: &Path,
    attempt: &AttemptId,
    relative_cwd: &Path,
    mounted: bool,
) -> Result<AttemptDirs, RunnerError> {
    if relative_cwd.is_absolute()
        || relative_cwd.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(RunnerError::InvalidWorkingDirectory {
            path: relative_cwd.to_path_buf(),
            reason: "working directory must be relative without parent traversal",
        });
    }
    let work_root = fs::canonicalize(work_directory).map_err(gang_os::PathIo::at(
        "canonicalize work directory",
        work_directory,
    ))?;
    let attempt_dir = work_root.join(attempt.as_str());
    let work_dir = attempt_dir.join("work");
    let tmp_dir = attempt_dir.join("tmp");
    if mounted {
        let tmp_dir = fs::canonicalize(&tmp_dir).map_err(gang_os::PathIo::at(
            "canonicalize action tmp directory",
            &tmp_dir,
        ))?;
        return Ok(AttemptDirs {
            work_root,
            attempt_dir,
            tmp_dir,
            working_dir: work_dir.join(relative_cwd),
        });
    }
    fs::create_dir_all(&work_dir).map_err(gang_os::PathIo::at(
        "create action work directory",
        &work_dir,
    ))?;
    fs::create_dir_all(&tmp_dir)
        .map_err(gang_os::PathIo::at("create action tmp directory", &tmp_dir))?;
    let target_cwd = if relative_cwd.as_os_str().is_empty() {
        work_dir.clone()
    } else {
        work_dir.join(relative_cwd)
    };
    fs::create_dir_all(&target_cwd).map_err(gang_os::PathIo::at(
        "create action working directory",
        &target_cwd,
    ))?;
    let canonical_work_dir = fs::canonicalize(&work_dir).map_err(gang_os::PathIo::at(
        "canonicalize action work directory",
        &work_dir,
    ))?;
    let canonical_tmp = fs::canonicalize(&tmp_dir).map_err(gang_os::PathIo::at(
        "canonicalize action tmp directory",
        &tmp_dir,
    ))?;
    let canonical_cwd = fs::canonicalize(&target_cwd).map_err(gang_os::PathIo::at(
        "canonicalize action working directory",
        &target_cwd,
    ))?;
    if !canonical_cwd.starts_with(&canonical_work_dir) {
        return Err(RunnerError::InvalidWorkingDirectory {
            path: relative_cwd.to_path_buf(),
            reason: "resolved working directory escapes action work directory",
        });
    }
    Ok(AttemptDirs {
        work_root,
        attempt_dir,
        tmp_dir: canonical_tmp,
        working_dir: canonical_cwd,
    })
}

async fn supervise_child<K: Clock>(
    wrapper: &mut LiveWrapper<'_>,
    spec: &RunSpec,
    started: Timestamp,
    clock: &K,
    kill_waiter: &KillWaiter,
) -> Result<Option<proto::KillReason>, RunnerError> {
    let deadline_remaining = spec
        .attempt_deadline
        .map(|deadline| deadline.saturating_duration_since(started));
    let mut deadline_sleep = pin!(sleep_optional(clock, deadline_remaining));
    let mut timeout_sleep = pin!(sleep_optional(clock, spec.timeout));

    let kill_reason = tokio::select! {
        biased;
        waited = wrapper.child.wait() => {
            waited.map_err(|source| RunnerError::Wait {
                entrypoint: spec.entrypoint.clone(),
                source,
            })?;
            return Ok(kill_waiter.reason());
        }
        reason = kill_waiter.wait() => reason,
        () = &mut deadline_sleep => proto::KillReason::DeadlineExceeded,
        () = &mut timeout_sleep => proto::KillReason::Timeout,
    };

    escalate_kill(wrapper, spec.kill_grace.get(), clock, &spec.entrypoint).await?;
    Ok(Some(kill_reason))
}

async fn escalate_kill<K: Clock>(
    wrapper: &mut LiveWrapper<'_>,
    kill_grace: Duration,
    clock: &K,
    entrypoint: &Path,
) -> Result<(), RunnerError> {
    let group = wrapper.group.as_ref();
    let child = &mut wrapper.child;
    // Step 1: graceful SIGTERM to the action's process group, wait up to kill_grace.
    if let Some(group) = group
        && let Err(error) = group.terminate()
    {
        tracing::warn!(%error, "failed to send SIGTERM to action process group");
    }
    if let Ok(waited) = clock.timeout(kill_grace, child.wait()).await {
        if let Some(group) = group {
            let _ = group.kill();
        }
        return waited.map(|_| ()).map_err(|source| RunnerError::Wait {
            entrypoint: entrypoint.to_path_buf(),
            source,
        });
    }

    // Step 2: prefer cgroup.kill when valid report.cgroup metadata exists so `gang exec` can still
    // leave the scope and emit its final side-channel report.
    if let Some(handoff) = &wrapper.handoff
        && let Some(cgroup) = wrapper.side_channel.read_cgroup_path()
        && handoff.owns(&cgroup)
        && gang_os::cgroup::kill(&cgroup).is_ok()
    {
        let settle = kill_grace.min(CGROUP_KILL_SETTLE_CAP);
        if let Ok(waited) = clock.timeout(settle, child.wait()).await {
            return waited.map(|_| ()).map_err(|source| RunnerError::Wait {
                entrypoint: entrypoint.to_path_buf(),
                source,
            });
        }
    }

    // Step 3: process-group SIGKILL, plus direct wrapper-PID SIGKILL fallback in case `gang exec`
    // moved into the worker's process group (`join_parent_group`).
    if let Some(group) = group
        && let Err(error) = group.kill()
    {
        tracing::warn!(%error, "failed to send SIGKILL to action process group");
    }
    kill_wrapper(child);
    #[cfg(target_os = "linux")]
    if let Some(admission) = &wrapper.admission.lease {
        return clock
            .timeout(admission.reap_grace(), child.wait())
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
            .map(|_| ())
            .map_err(|source| RunnerError::Wait {
                entrypoint: entrypoint.to_path_buf(),
                source,
            });
    }
    child
        .wait()
        .await
        .map(|_| ())
        .map_err(|source| RunnerError::Wait {
            entrypoint: entrypoint.to_path_buf(),
            source,
        })
}

fn kill_wrapper(child: &mut Child) {
    if let Err(error) = child.start_kill()
        && error.kind() != io::ErrorKind::InvalidInput
    {
        tracing::warn!(%error, "failed to send SIGKILL to action wrapper pid");
    }
}

async fn sleep_optional<K: Clock>(clock: &K, duration: Option<Duration>) {
    match duration {
        Some(duration) => clock.sleep(duration).await,
        None => std::future::pending().await,
    }
}

struct PipeTask(JoinHandle<Result<CapturedOutput, RunnerError>>);

impl Drop for PipeTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn drain_bounded<R: AsyncRead + Unpin>(
    mut reader: R,
    limit: usize,
    path: PathBuf,
) -> Result<CapturedOutput, RunnerError> {
    let mut bytes = Vec::new();
    let mut spool: Option<tokio::fs::File> = None;
    let mut chunk = vec![0_u8; 16 * 1024];
    loop {
        let count = reader
            .read(&mut chunk)
            .await
            .map_err(gang_os::PathIo::at("read action output pipe", &path))?;
        if count == 0 {
            break;
        }
        if spool.is_none() && count > limit.saturating_sub(bytes.len()) {
            // Never follow or overwrite an action-created entry at the spool location.
            let fd = rustix::fs::open(
                &path,
                rustix::fs::OFlags::WRONLY
                    | rustix::fs::OFlags::CREATE
                    | rustix::fs::OFlags::EXCL
                    | rustix::fs::OFlags::NOFOLLOW
                    | rustix::fs::OFlags::CLOEXEC,
                rustix::fs::Mode::from_raw_mode(0o600),
            )
            .map_err(|source| {
                gang_os::PathIo::new("create action output spool", &path, source.into())
            })?;
            let mut file = tokio::fs::File::from_std(fs::File::from(fd));
            file.write_all(&bytes)
                .await
                .map_err(gang_os::PathIo::at("write action output spool", &path))?;
            bytes = Vec::new();
            spool = Some(file);
        }
        if let Some(file) = &mut spool {
            file.write_all(&chunk[..count])
                .await
                .map_err(gang_os::PathIo::at("write action output spool", &path))?;
        } else {
            bytes.extend_from_slice(&chunk[..count]);
        }
    }
    if let Some(mut file) = spool {
        file.flush()
            .await
            .map_err(gang_os::PathIo::at("flush action output spool", &path))?;
        Ok(CapturedOutput::File(path))
    } else {
        Ok(CapturedOutput::Bytes(bytes))
    }
}

async fn collect_pipe<K: Clock>(
    task: Option<PipeTask>,
    clock: &K,
) -> Result<CapturedOutput, RunnerError> {
    let Some(mut handle) = task else {
        return Ok(CapturedOutput::default());
    };
    let source = match clock.timeout(POST_EXIT_PIPE_DRAIN_CAP, &mut handle.0).await {
        Ok(Ok(output)) => return output,
        Ok(Err(error)) => io::Error::other(error),
        Err(_) => {
            handle.0.abort();
            let _ = (&mut handle.0).await;
            io::Error::new(
                io::ErrorKind::TimedOut,
                "action output pipe did not reach EOF",
            )
        }
    };
    Err(gang_os::PathIo::new("collect action output", Path::new("stdout/stderr"), source).into())
}

fn timestamp_to_proto(timestamp: Timestamp) -> prost_types::Timestamp {
    let millis = timestamp.as_unix_millis();
    let seconds = i64::try_from(millis / 1_000).unwrap_or(i64::MAX);
    let nanos = i32::try_from((millis % 1_000) * 1_000_000).unwrap_or(0);
    prost_types::Timestamp { seconds, nanos }
}

const fn kill_reason_i32(reason: proto::KillReason) -> i32 {
    reason as i32
}

fn kill_reason_status(reason: proto::KillReason) -> rpc_proto::Status {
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
            "action exceeded its disk reservation",
        ),
        proto::KillReason::Unspecified => (rpc_proto::Code::Aborted, "attempt terminated"),
    };
    rpc_proto::Status {
        code: code as i32,
        message: message.to_owned(),
        details: Vec::new(),
    }
}

/// Marks the worker process as a `Linux` child subreaper so orphaned descendants of actions
/// reparent here instead of PID 1.
///
/// On non-`Linux` platforms this is a no-op returning `Ok(())`.
///
/// # Errors
///
/// Returns an OS I/O error if `prctl(PR_SET_CHILD_SUBREAPER)` fails on `Linux`.
pub fn become_subreaper() -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        rustix::process::set_child_subreaper(Some(rustix::process::getpid())).map_err(Into::into)
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(())
    }
}

/// Reaps orphaned zombie children whose `PPID` is this process and that were already observed as
/// zombies in `seen_last` (avoiding interference with freshly exited direct `tokio::process::Child`
/// handles).
///
/// Returns `(reaped_count, currently_observed_zombies)`. On non-`Linux` platforms this is a no-op.
#[must_use]
pub fn reap_orphaned_zombies(seen_last: &BTreeSet<u32>) -> (usize, BTreeSet<u32>) {
    #[cfg(target_os = "linux")]
    {
        reap_orphaned_zombies_linux(seen_last)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = seen_last;
        (0, BTreeSet::new())
    }
}

#[cfg(target_os = "linux")]
fn reap_orphaned_zombies_linux(seen_last: &BTreeSet<u32>) -> (usize, BTreeSet<u32>) {
    use rustix::process::{Pid, WaitOptions, waitpid};

    let self_pid = std::process::id();
    let Ok(entries) = fs::read_dir("/proc") else {
        return (0, BTreeSet::new());
    };
    let mut reaped = 0_usize;
    let mut observed = BTreeSet::new();
    for entry in entries.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        let Ok(stat) = fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        let Some((state, parent_pid)) = parse_proc_state_and_ppid(&stat) else {
            continue;
        };
        if state != 'Z' || parent_pid != self_pid {
            continue;
        }
        if seen_last.contains(&pid)
            && let Some(raw_pid) = i32::try_from(pid).ok().and_then(Pid::from_raw)
            && matches!(waitpid(Some(raw_pid), WaitOptions::NOHANG), Ok(Some(_)))
        {
            reaped = reaped.saturating_add(1);
            continue;
        }
        observed.insert(pid);
    }
    (reaped, observed)
}

/// Parses `(state_char, ppid)` from a `Linux` `/proc/<pid>/stat` line.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn parse_proc_state_and_ppid(stat: &str) -> Option<(char, u32)> {
    let (_, after_comm) = stat.rsplit_once(')')?;
    let mut fields = after_comm.split_whitespace();
    let state = fields.next()?.chars().next()?;
    let ppid = fields.next()?.parse::<u32>().ok()?;
    Some((state, ppid))
}

/// Starts the single process-wide child subreaper and background orphan-zombie reaper once.
pub fn start_orphan_reaper() {
    static REAPER: std::sync::Once = std::sync::Once::new();
    REAPER.call_once(|| {
        if let Err(error) = become_subreaper() {
            tracing::warn!(
                %error,
                "cannot become child subreaper; orphaned action descendants will not be reaped here"
            );
        }
        drop(tokio::spawn(async {
            let mut seen_last = BTreeSet::new();
            loop {
                tokio::time::sleep(ORPHAN_REAP_INTERVAL).await;
                let (reaped, seen) =
                    tokio::task::spawn_blocking(move || reap_orphaned_zombies(&seen_last))
                        .await
                        .unwrap_or_default();
                seen_last = seen;
                if reaped > 0 {
                    tracing::info!(reaped, "reaped orphaned zombie descendants");
                }
            }
        }));
    });
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::ffi::{OsStr, OsString};
    use std::num::NonZeroUsize;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::process::Stdio;
    use std::sync::Arc;
    use std::time::Duration;

    use gang_clock::{Clock, SystemClock, TestClock};
    use gang_config::DiskEnforcement;
    use gang_config::DiskTuning;
    use gang_config::MemoryEnforcement;
    use gang_config::MemoryTuning;
    use gang_reapi::leadingterm::gang::worker::v1::KillReason;
    use gang_spi::{
        CPU_COUNT_ENV, MAX_RO_BINDS, MEMORY_KB_ENV, NETWORK_ENV, SIDE_CHANNEL_FILE_ENV,
    };
    use gang_testkit::ChildTest;
    use gang_types::{AttemptId, CpuWeight, property};
    use gang_types::{NonZeroBytes, NonZeroDuration, Percent};
    use parking_lot::Mutex;

    use super::*;
    use crate::worker_sampling::{
        AttemptCgroupSample, GraveyardPending, MemoryPoolSample, SampleProbe, SamplingConfig,
        WorkerSampler, kill_channel,
    };

    #[test]
    fn mounted_attempt_uses_lexical_working_directory() -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let attempt = AttemptId::try_new("mounted-attempt")?;
        let attempt_dir = root.path().join(attempt.as_str());
        fs::create_dir_all(attempt_dir.join("tmp"))?;
        let dirs = prepare_attempt_dirs(root.path(), &attempt, Path::new("nested/cwd"), true)?;
        assert_eq!(dirs.working_dir, dirs.attempt_dir.join("work/nested/cwd"));
        assert!(!attempt_dir.join("work").exists());
        assert!(matches!(
            prepare_attempt_dirs(root.path(), &attempt, Path::new("../escape"), true),
            Err(RunnerError::InvalidWorkingDirectory { .. })
        ));
        Ok(())
    }

    const ENV_DUMP_CHILD: ChildTest = ChildTest::new("worker_runner::tests::env_dump_child");
    const GROUP_SLEEPER_CHILD: ChildTest =
        ChildTest::new("worker_runner::tests::group_sleeper_child");
    const GRANDCHILD_SLEEPER: ChildTest =
        ChildTest::new("worker_runner::tests::grandchild_sleeper");
    const REPORT_WRITER_CHILD: ChildTest =
        ChildTest::new("worker_runner::tests::report_writer_child");
    const ACTION_REPORT_CHILD: ChildTest =
        ChildTest::new("worker_runner::tests::action_report_child");
    const SCRATCH_READER_CHILD: ChildTest =
        ChildTest::new("worker_runner::tests::scratch_reader_child");

    #[test]
    fn aborted_wrapper_hands_off_a_scope_published_after_spawn() -> gang_testkit::TestResult {
        run_gated(async {
            let temp = tempfile::tempdir()?;
            let root = fs::canonicalize(temp.path())?;
            let spec = child_spec(&root, "aborted", GRANDCHILD_SLEEPER)?;
            let dirs = prepare_attempt_dirs(&root, &spec.attempt, Path::new(""), false)?;
            let pool = ActionMemoryPool {
                cgroup: root.join("pool"),
                capacity: NonZeroBytes::new(gang_types::Bytes::new(1024)).unwrap(),
                cleanup: gang_spi::CgroupCleanup {
                    max_retries: 0,
                    ..Default::default()
                },
                removal_timeout: Duration::ZERO,
                removal_poll: NonZeroDuration::from_millis(1),
                task_scopes: None,
            };
            let graveyard = Graveyard::open(
                &root,
                NonZeroUsize::MIN,
                Arc::new(GraveyardPending::new()),
                None,
                pool.cleanup,
            )
            .await?;
            let (mut command, side_channel) = wrapper_command(&spec, &dirs, Some(&pool), None)?;
            let child = command.spawn()?;
            let creator = child.id().ok_or("missing wrapper PID")?;
            let channel = side_channel.dir().to_path_buf();
            let mut guard = WrapperGuard::new();
            #[cfg(target_os = "linux")]
            let transfers = {
                let config = gang_config::WorkerVfsConfig::default();
                let slots = crate::vfs_capacity::LeaseSlots::new(
                    None,
                    &config,
                    property::MILLICORES_PER_CORE,
                    gang_types::WorkerLifetime::SingleUse,
                )?;
                Arc::new(crate::vfs_broker::LeaseTransfers::new(
                    1,
                    slots,
                    &config,
                    NonZeroUsize::MIN,
                    crate::vfs_broker::ReapPolicy::default(),
                ))
            };
            #[cfg(target_os = "linux")]
            let admission = WrapperAdmission::new(
                Some(transfers.admit().ok_or("missing admission")?),
                Some(creator),
            );
            #[cfg(not(target_os = "linux"))]
            let admission = WrapperAdmission { lease: None };
            guard.live = Some(LiveWrapper {
                admission,
                handoff: ScopeHandoff::for_child(Some(creator), Some((&graveyard, &pool))),
                group: ProcessGroup::of(&child),
                child,
                side_channel,
            });

            let scope = pool.cgroup.join(format!("{creator}-1-0"));
            fs::create_dir_all(&scope)?;
            let kill_file = scope.join("cgroup.kill");
            fs::write(&kill_file, "0")?;
            fs::write(
                channel.join(crate::worker_sampling::REPORT_CGROUP_FILE),
                scope.as_os_str().as_bytes(),
            )?;

            let handoff = guard
                .handoff_aborted(false)
                .ok_or("missing scope handoff")?;
            #[cfg(target_os = "linux")]
            assert!(
                transfers.admit().is_none(),
                "handoff returned admission before reaping the wrapper"
            );
            tokio::time::timeout(Duration::from_secs(15), handoff).await??;
            #[cfg(target_os = "linux")]
            assert!(
                transfers.admit().is_some(),
                "reaped wrapper retained admission"
            );
            assert_eq!(fs::read_to_string(kill_file)?, "1");
            assert!(!channel.exists());
            assert!(guard.handoff_aborted(false).is_none());
            Ok(())
        })
    }

    #[test]
    fn retired_scope_requires_the_wrappers_full_scope_name() {
        assert!(scope_belongs_to(Path::new("/actions/123-456-0"), 123));
        for path in [
            "/actions/12-456-0",
            "/actions/123-456",
            "/actions/123-456-0-extra",
            "/actions/123-456-+0",
        ] {
            assert!(
                !scope_belongs_to(Path::new(path), 123),
                "unexpected scope: {path}"
            );
        }
    }

    #[ignore = "child test helper reading staged scratch input"]
    #[test]
    fn scratch_reader_child() -> Result<(), Box<dyn std::error::Error>> {
        let scratch = PathBuf::from(std::env::var_os("TEST_TMPDIR").ok_or("missing TEST_TMPDIR")?);
        assert_eq!(fs::read(scratch.join("seed"))?, b"seeded input");
        let report =
            PathBuf::from(std::env::var_os(SIDE_CHANNEL_FILE_ENV).ok_or("missing report")?);
        assert!(!report.with_file_name("ephemeral_dirs").exists());
        fs::write(scratch.join("output"), [0x5a; 8192])?;
        write_action_report(&ActionReport::new(
            ReportedAction::ActionExited { code: 0 },
            None,
        ))?;
        SCRATCH_READER_CHILD.complete();
        Ok(())
    }

    #[test]
    fn short_attempt_records_disk_without_a_sampling_tick() -> Result<(), Box<dyn std::error::Error>>
    {
        run_gated(async {
            let work = tempfile::tempdir()?;
            let root = work.path().canonicalize()?;
            fs::create_dir_all(root.join("seeded/work/scratch"))?;
            fs::write(root.join("seeded/work/scratch/seed"), b"seeded input")?;
            let mut spec = child_spec(&root, "seeded", SCRATCH_READER_CHILD)?;
            spec.environment
                .push(("TEST_TMPDIR".into(), "scratch".into()));
            let (trigger, waiter) = kill_channel();
            let registry = SamplingRegistry::new(
                gang_config::CpuTuning::default(),
                MemoryTuning::default(),
                DiskTuning::default(),
            );
            let outcome = run_attempt(
                &spec,
                &SystemClock::new(),
                Some(&registry),
                waiter,
                trigger,
                None,
            )
            .await?;
            assert_eq!(outcome.exit_code, 0);
            assert!(!outcome.usage.sampled);
            let executed = outcome.to_executed_proto(&spec.attempt);
            assert!(
                executed
                    .usage
                    .and_then(|usage| usage.peak_disk_bytes)
                    .is_some_and(|bytes| bytes >= 8192)
            );
            let CapturedOutput::Bytes(stdout) = outcome.stdout else {
                return Err("expected captured output".into());
            };
            assert!(SCRATCH_READER_CHILD.completed_in(&String::from_utf8(stdout)?));
            Ok(())
        })
    }

    fn child_spec(
        work_dir: &Path,
        attempt: &str,
        child: ChildTest,
    ) -> Result<RunSpec, Box<dyn std::error::Error>> {
        let exe = std::env::current_exe()?;
        let argv = child.arguments().into_iter().map(OsString::from).collect();
        Ok(RunSpec {
            attempt: AttemptId::try_new(attempt)?,
            entrypoint: exe,
            argv,
            work_directory: work_dir.to_path_buf(),
            working_directory: PathBuf::new(),
            environment: Vec::new(),
            platform: HashMap::new(),
            output_paths: Vec::new(),
            side_channel: SideChannelInputs::default(),
            reserved_memory_bytes: 0,
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_disk_bytes: 0,
            timeout: Some(Duration::from_secs(15)),
            attempt_deadline: None,
            kill_grace: NonZeroDuration::from_millis(150),
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
        })
    }

    struct BrokenPipeReader;

    impl AsyncRead for BrokenPipeReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "injected pipe read failure",
            )))
        }
    }

    #[tokio::test]
    async fn capture_propagates_pipe_read_failure() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::TempDir::new()?;
        let result = drain_bounded(BrokenPipeReader, 32, tmp.path().join("stdout")).await;
        assert!(
            matches!(result, Err(RunnerError::Io(ref error)) if error.source.kind() == io::ErrorKind::BrokenPipe)
        );
        let task = PipeTask(tokio::spawn(async move { result }));
        assert!(
            collect_pipe(Some(task), &SystemClock::new()).await.is_err(),
            "pipe collection swallowed a capture error"
        );
        Ok(())
    }

    #[tokio::test]
    async fn capture_spills_complete_stream_and_keeps_small_output_in_memory()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::TempDir::new()?;
        let path = tmp.path().join("stdout");
        let small = drain_bounded(&b"small"[..], 32, path.clone()).await?;
        assert_eq!(small, CapturedOutput::Bytes(b"small".to_vec()));
        assert!(!path.exists());
        let payload = vec![b'x'; 3 * 1024 * 1024 + 7];
        let captured = drain_bounded(payload.as_slice(), 32, path.clone()).await?;
        assert_eq!(captured, CapturedOutput::File(path.clone()));
        assert_eq!(fs::metadata(&path)?.len(), payload.len() as u64);
        assert_eq!(fs::read(&path)?, payload);
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);
        Ok(())
    }

    #[ignore = "child test helper for clean environment verification"]
    #[test]
    fn env_dump_child() -> Result<(), Box<dyn std::error::Error>> {
        let cwd = std::env::current_dir()?;
        println!("CWD={}", cwd.display());
        let mut vars: Vec<(OsString, OsString)> = std::env::vars_os().collect();
        vars.sort();
        for (key, value) in vars {
            println!("ENV:{}={}", key.to_string_lossy(), value.to_string_lossy());
        }
        write_action_report(&ActionReport::new(
            ReportedAction::ActionExited { code: 0 },
            None,
        ))?;
        ENV_DUMP_CHILD.complete();
        Ok(())
    }

    #[ignore = "child test helper spawning a descendant in the same process group"]
    #[test]
    fn group_sleeper_child() -> Result<(), Box<dyn std::error::Error>> {
        let pid_file = std::env::var_os("PID_RECORD_FILE").ok_or("missing PID_RECORD_FILE")?;
        let ignore_term = std::env::var_os("IGNORE_SIGTERM").is_some();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async move {
            let _term = if ignore_term {
                Some(tokio::signal::unix::signal(
                    tokio::signal::unix::SignalKind::terminate(),
                )?)
            } else {
                None
            };
            let mut grandchild = GRANDCHILD_SLEEPER
                .command()?
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?;
            let child_pid = grandchild.id();
            fs::write(&pid_file, format!("{}\n{child_pid}\n", std::process::id()))?;
            if ignore_term {
                tokio::time::sleep(Duration::from_mins(1)).await;
            } else {
                let _ = grandchild.wait();
            }
            Ok::<(), Box<dyn std::error::Error>>(())
        })?;
        Ok(())
    }

    #[ignore = "grandchild sleeper helper"]
    #[test]
    fn grandchild_sleeper() -> Result<(), Box<dyn std::error::Error>> {
        if std::env::var_os("IGNORE_SIGTERM").is_some() {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            runtime.block_on(async {
                let _term =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
                tokio::time::sleep(Duration::from_mins(1)).await;
                Ok::<(), io::Error>(())
            })?;
        } else {
            std::thread::sleep(Duration::from_mins(1));
        }
        Ok(())
    }

    fn run_gated<F, T>(future: F) -> Result<T, Box<dyn std::error::Error>>
    where
        F: Future<Output = Result<T, Box<dyn std::error::Error>>>,
    {
        let _spawn = gang_testkit::fork_gate::spawner();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(future)
    }

    struct SyntheticPressureProbe {
        pool: Mutex<MemoryPoolSample>,
    }

    struct SharedSyntheticProbe(Arc<SyntheticPressureProbe>);

    impl SampleProbe for SharedSyntheticProbe {
        fn read_attempt_cgroup_path(&self, side_channel_dir: &Path) -> Option<PathBuf> {
            Some(side_channel_dir.join("synthetic-cg"))
        }

        fn read_attempt_cgroup(&self, _cgroup: &Path) -> AttemptCgroupSample {
            AttemptCgroupSample {
                current_memory_bytes: Some(256 * 1024 * 1024),
                working_set_memory_bytes: None,
                peak_memory_bytes: Some(300 * 1024 * 1024),
                cpu_time: Some(Duration::from_millis(45)),
                cpu_psi_total_usec: None,
                io_psi_total_usec: None,
                oom_kills: 0,
            }
        }

        fn read_attempt_disk(&self, _attempt_dir: &Path) -> Option<u64> {
            Some(12_345)
        }

        fn read_memory_pool(&self, _pool_cgroup: &Path) -> MemoryPoolSample {
            *self.0.pool.lock()
        }

        fn read_disk_space(&self, _work_dir: &Path) -> Option<gang_scheduler::DiskSample> {
            None
        }
    }

    const KIB: u64 = 1024;

    /// The outcome of a natural exit whose final scope reading is `sample` and whose sandbox
    /// reported `report`, with no live sampling.
    fn natural_exit(sample: AttemptCgroupSample, report: gang_spi::ActionUsage) -> RunOutcome {
        let (usage, kill) = collect_final_usage(Some(sample), Some(report), None, None);
        assert_eq!(kill, None, "a natural exit");
        RunOutcome {
            exit_code: 0,
            stdout: CapturedOutput::default(),
            stderr: CapturedOutput::default(),
            usage,
            sandbox_usage: Some(report),
            kill,
            started: Timestamp::from_unix_millis(1_000),
            finished: Timestamp::from_unix_millis(2_000),
        }
    }

    /// The peak the `Executed` report carries and the peak the action result reports.
    fn reported_peaks(outcome: &RunOutcome) -> (Option<u64>, Option<u64>) {
        let attempt = AttemptId::from_random_bytes([7; 16]);
        let executed = outcome
            .to_executed_proto(&attempt)
            .usage
            .and_then(|usage| usage.peak_memory_bytes);
        let action_result = outcome
            .action_usage()
            .and_then(|usage| usage.peak_memory)
            .map(gang_types::Bytes::get);
        (executed, action_result)
    }

    #[test]
    fn the_executed_report_and_the_action_result_carry_the_working_set() {
        // Cache-heavy: the scope's high-water mark, which the sandbox also reports, counts page
        // cache the working set excludes.
        let working_set = 160_172 * KIB;
        let kernel = 197_984 * KIB;
        let outcome = natural_exit(
            AttemptCgroupSample {
                current_memory_bytes: Some(190_000 * KIB),
                working_set_memory_bytes: Some(working_set),
                peak_memory_bytes: Some(kernel),
                cpu_time: Some(Duration::from_secs(1)),
                cpu_psi_total_usec: None,
                io_psi_total_usec: None,
                oom_kills: 0,
            },
            gang_spi::ActionUsage {
                peak_memory: Some(gang_types::Bytes::new(kernel)),
                cpu_time: Duration::from_secs(1),
                oom_kills: Some(0),
            },
        );
        assert_eq!(
            reported_peaks(&outcome),
            (Some(working_set), Some(working_set)),
            "the scheduler and the client see one peak: the working set, not page cache"
        );
    }

    #[test]
    fn without_a_working_set_both_carry_the_kernel_peak() {
        let kernel = 197_984 * KIB;
        let outcome = natural_exit(
            AttemptCgroupSample {
                current_memory_bytes: None,
                working_set_memory_bytes: None,
                peak_memory_bytes: Some(kernel),
                cpu_time: Some(Duration::from_secs(1)),
                cpu_psi_total_usec: None,
                io_psi_total_usec: None,
                oom_kills: 0,
            },
            gang_spi::ActionUsage {
                peak_memory: Some(gang_types::Bytes::new(kernel)),
                cpu_time: Duration::from_secs(1),
                oom_kills: Some(0),
            },
        );
        assert_eq!(
            reported_peaks(&outcome),
            (Some(kernel), Some(kernel)),
            "with no sampled working set, both fall back to memory.peak"
        );
    }

    #[test]
    fn final_usage_keeps_cpu_pressure_present_zero_and_absent_distinct() {
        let report = gang_spi::ActionUsage {
            peak_memory: Some(gang_types::Bytes::new(1024)),
            cpu_time: Duration::from_secs(1),
            oom_kills: Some(0),
        };
        let with_psi = natural_exit(
            AttemptCgroupSample {
                cpu_psi_total_usec: Some(75_000),
                io_psi_total_usec: None,
                ..AttemptCgroupSample::default()
            },
            report,
        );
        assert_eq!(with_psi.usage.cpu_pressure, Some(Duration::from_millis(75)));

        let with_zero = natural_exit(
            AttemptCgroupSample {
                cpu_psi_total_usec: Some(0),
                io_psi_total_usec: None,
                ..AttemptCgroupSample::default()
            },
            report,
        );
        assert_eq!(with_zero.usage.cpu_pressure, Some(Duration::ZERO));

        let absent = natural_exit(
            AttemptCgroupSample {
                cpu_psi_total_usec: None,
                io_psi_total_usec: None,
                ..AttemptCgroupSample::default()
            },
            report,
        );
        assert_eq!(
            absent.usage.cpu_pressure, None,
            "absent cpu.pressure must stay None, never zero"
        );
    }

    #[test]
    fn final_usage_keeps_io_pressure_present_zero_and_absent_distinct() {
        let report = gang_spi::ActionUsage {
            peak_memory: Some(gang_types::Bytes::new(1024)),
            cpu_time: Duration::from_secs(1),
            oom_kills: Some(0),
        };
        let with_io = natural_exit(
            AttemptCgroupSample {
                io_psi_total_usec: Some(22_000_000),
                ..AttemptCgroupSample::default()
            },
            report,
        );
        assert_eq!(with_io.usage.io_pressure, Some(Duration::from_secs(22)));
        assert_eq!(with_io.usage.cpu_pressure, None, "CPU PSI was not read");

        let with_zero = natural_exit(
            AttemptCgroupSample {
                io_psi_total_usec: Some(0),
                ..AttemptCgroupSample::default()
            },
            report,
        );
        assert_eq!(with_zero.usage.io_pressure, Some(Duration::ZERO));

        let absent = natural_exit(AttemptCgroupSample::default(), report);
        assert_eq!(
            absent.usage.io_pressure, None,
            "absent io.pressure must stay None, never zero"
        );
    }

    #[ignore = "child test helper writing side-channel report"]
    #[test]
    fn report_writer_child() -> Result<(), Box<dyn std::error::Error>> {
        let report_path = PathBuf::from(
            std::env::var_os(SIDE_CHANNEL_FILE_ENV).ok_or("missing side-channel env")?,
        );
        let pool = PathBuf::from(std::env::var_os("TEST_ACTION_POOL").ok_or("missing test pool")?);
        let scope = pool.join(format!("{}-123-0", std::process::id()));
        fs::write(
            report_path.with_file_name("report.cgroup"),
            scope.as_os_str().as_bytes(),
        )?;
        write_action_report(&ActionReport::new(
            ReportedAction::ActionExited { code: 137 },
            Some(gang_spi::ActionUsage {
                peak_memory: Some(gang_types::Bytes::new(4096 * 1024)),
                cpu_time: Duration::from_millis(1),
                oom_kills: Some(1),
            }),
        ))?;
        REPORT_WRITER_CHILD.complete();
        Ok(())
    }

    fn process_alive(pid: u32) -> bool {
        let Some(raw) = i32::try_from(pid)
            .ok()
            .and_then(rustix::process::Pid::from_raw)
        else {
            return false;
        };
        if rustix::process::test_kill_process(raw).is_err() {
            return false;
        }
        #[cfg(target_os = "linux")]
        if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat"))
            && let Some((_, rest)) = stat.rsplit_once(')')
            && matches!(rest.trim_start().as_bytes().first(), Some(b'Z' | b'X'))
        {
            return false;
        }
        true
    }

    async fn wait_for_pids(pid_file: &Path) -> Result<(u32, u32), Box<dyn std::error::Error>> {
        for _ in 0..200 {
            if let Ok(text) = fs::read_to_string(pid_file) {
                let mut lines = text.lines();
                if let (Some(a), Some(b)) = (lines.next(), lines.next())
                    && let (Ok(leader), Ok(grandchild)) = (a.parse::<u32>(), b.parse::<u32>())
                {
                    return Ok((leader, grandchild));
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Err("timed out waiting for child pid file".into())
    }

    #[test]
    fn ephemeral_scratch_rejects_overlaps_and_unsafe_paths()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let action = root.path().join("action");
        let channel = root.path().join("channel");
        fs::create_dir_all(action.join("work"))?;
        fs::create_dir(&channel)?;
        fs::create_dir_all(action.join("work/seeded"))?;
        fs::write(action.join("work/seeded/seed"), b"input")?;
        publish_ephemeral_dir(
            &action,
            Path::new(""),
            &[("TEST_TMPDIR".into(), "seeded".into())],
            &[],
            &[],
            &channel,
        );
        assert!(!channel.join("ephemeral_dirs").exists());
        for (cwd, tmp, expected) in [
            ("", "tmp/a", "work/tmp/a\0"),
            ("sub", "tmp/a", "work/sub/tmp/a\0"),
        ] {
            publish_ephemeral_dir(
                &action,
                Path::new(cwd),
                &[("TEST_TMPDIR".into(), tmp.into())],
                &[],
                &[],
                &channel,
            );
            assert_eq!(
                fs::read(channel.join("ephemeral_dirs"))?,
                expected.as_bytes()
            );
            fs::remove_file(channel.join("ephemeral_dirs"))?;
        }
        for value in ["/absolute", "../escape", ".", "link/nested"] {
            if value.starts_with("link") {
                std::os::unix::fs::symlink(root.path(), action.join("work/link"))?;
            }
            publish_ephemeral_dir(
                &action,
                Path::new(""),
                &[("TEST_TMPDIR".into(), value.into())],
                &[],
                &[],
                &channel,
            );
            assert!(!channel.join("ephemeral_dirs").exists(), "accepted {value}");
        }
        for output in ["tmp", "tmp/a", "tmp/a/out"] {
            publish_ephemeral_dir(
                &action,
                Path::new(""),
                &[("TEST_TMPDIR".into(), "tmp/a".into())],
                &[output.into()],
                &[],
                &channel,
            );
            assert!(
                !channel.join("ephemeral_dirs").exists(),
                "accepted output {output}"
            );
        }
        let bind = ReadOnlyBind {
            source: root.path().into(),
            target: "work/tmp".into(),
        };
        publish_ephemeral_dir(
            &action,
            Path::new(""),
            &[("TEST_TMPDIR".into(), "tmp/a".into())],
            &[],
            &[bind],
            &channel,
        );
        assert!(!channel.join("ephemeral_dirs").exists());
        Ok(())
    }

    #[test]
    #[allow(deprecated)]
    fn every_declared_output_field_blocks_ephemeral_scratch()
    -> Result<(), Box<dyn std::error::Error>> {
        use gang_reapi::build::bazel::remote::execution::v2::Command as ReapiCommand;
        let root = tempfile::tempdir()?;
        let action = root.path().join("action");
        let channel = root.path().join("channel");
        fs::create_dir_all(action.join("work"))?;
        fs::create_dir(&channel)?;
        for command in [
            ReapiCommand {
                output_paths: vec!["tmp/out".into()],
                ..Default::default()
            },
            ReapiCommand {
                output_files: vec!["tmp/out".into()],
                ..Default::default()
            },
            ReapiCommand {
                output_directories: vec!["tmp/out".into()],
                ..Default::default()
            },
        ] {
            publish_ephemeral_dir(
                &action,
                Path::new(""),
                &[("TEST_TMPDIR".into(), "tmp".into())],
                &declared_output_paths(&command),
                &[],
                &channel,
            );
            assert!(!channel.join("ephemeral_dirs").exists());
        }
        Ok(())
    }

    #[test]
    fn side_channel_format_matches_gang_exec_byte_for_byte()
    -> Result<(), Box<dyn std::error::Error>> {
        let work = tempfile::tempdir()?;
        let canonical = work.path().canonicalize()?;
        let attempt = AttemptId::try_new("attempt-side-channel")?;
        let inputs = SideChannelInputs {
            cpu_weight: Some(CpuWeight::GATE),
            read_only_trees: vec![
                ReadOnlyBind {
                    source: PathBuf::from("/fast-cas/trees/a"),
                    target: PathBuf::from("work/external/toolchain"),
                },
                ReadOnlyBind {
                    source: PathBuf::from("/fast-cas/trees/b"),
                    target: PathBuf::from("work/external/sdk"),
                },
            ],
        };
        let sc = SideChannelDir::create(&canonical, &attempt, &inputs)?;
        let dir = sc.dir().to_path_buf();
        assert_eq!(dir, canonical.join(".side_channels/attempt-side-channel"));
        assert_eq!(sc.report_path(), dir.join("report"));

        let mode = fs::metadata(&dir)?.permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        assert_eq!(fs::read_to_string(dir.join("cpu_weight"))?, "1000");

        let expected_trees =
            b"/fast-cas/trees/a\0work/external/toolchain\0/fast-cas/trees/b\0work/external/sdk\0";
        assert_eq!(fs::read(dir.join("read_only_trees"))?, expected_trees);

        // Drop cleans up `.side_channels/<attempt_id>/` automatically.
        drop(sc);
        assert!(!dir.exists());

        // Validation matches gang-exec rules: > MAX_RO_BINDS and traversal targets rejected.
        let too_many: Vec<ReadOnlyBind> = (0..=MAX_RO_BINDS)
            .map(|i| ReadOnlyBind {
                source: PathBuf::from(format!("/cas/{i}")),
                target: PathBuf::from(format!("work/t-{i}")),
            })
            .collect();
        assert!(matches!(
            encode_read_only_trees(&too_many),
            Err(RunnerError::TooManyReadOnlyTrees {
                count,
                max: MAX_RO_BINDS
            }) if count == MAX_RO_BINDS + 1
        ));
        for (src, dst) in [
            ("relative/src", "work/ok"),
            ("/cas/../escape", "work/ok"),
            ("/cas/ok", "/abs/target"),
            ("/cas/ok", "../escape"),
            ("/cas/ok", ".side_channels/x"),
            ("/cas/ok", ".graveyard/x"),
        ] {
            assert!(matches!(
                encode_read_only_trees(&[ReadOnlyBind {
                    source: PathBuf::from(src),
                    target: PathBuf::from(dst),
                }]),
                Err(RunnerError::InvalidReadOnlyTree { .. })
            ));
        }
        Ok(())
    }

    #[test]
    fn inaccessible_overlay_work_does_not_break_attempt_sampling_or_cleanup()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::worker_sampling::{GraveyardPending, SystemProbe};

        let root = tempfile::tempdir()?;
        let attempt = AttemptId::try_new("overlay-sampling")?;
        let attempt_dir = root.path().join(attempt.as_str());
        let upper = attempt_dir.join(".overlays/0/upper");
        fs::create_dir_all(&upper)?;
        fs::write(upper.join("output"), vec![1; 8192])?;
        let inputs = SideChannelInputs {
            cpu_weight: None,
            read_only_trees: vec![ReadOnlyBind {
                source: PathBuf::from("/cache/tree"),
                target: PathBuf::from("work/tree"),
            }],
        };
        let channel = SideChannelDir::create(root.path(), &attempt, &inputs)?;
        let private_work = channel.dir().join("overlay-work/0/work");
        fs::create_dir(&private_work)?;
        fs::set_permissions(&private_work, fs::Permissions::from_mode(0o000))?;
        let probe = SystemProbe::new(Arc::new(GraveyardPending::new()));
        assert!(
            probe
                .read_attempt_disk(&attempt_dir)
                .is_some_and(|bytes| bytes > 0)
        );
        #[cfg(not(target_os = "linux"))]
        fs::set_permissions(&private_work, fs::Permissions::from_mode(0o700))?;
        let channel_path = channel.dir().to_path_buf();
        channel.cleanup()?;
        assert!(!channel_path.exists());
        Ok(())
    }

    fn parse_env_dump(stdout: &str) -> BTreeMap<String, String> {
        let mut env_map = BTreeMap::new();
        for line in stdout.lines() {
            if let Some(pair) = line.strip_prefix("ENV:")
                && let Some((k, v)) = pair.split_once('=')
            {
                env_map.insert(k.to_owned(), v.to_owned());
            }
        }
        env_map
    }

    #[test]
    fn clean_environment_isolation_defaults_overrides_and_reserved_enforcement()
    -> Result<(), Box<dyn std::error::Error>> {
        run_gated(async {
            let work = tempfile::tempdir()?;
            let canonical_work = work.path().canonicalize()?;

            // Case 1: default PWD & TMPDIR, ambient vars dropped, non-reserved GANG_* kept,
            // spoofed reserved GANG_* overwritten or removed when absent from platform.
            let mut spec = child_spec(&canonical_work, "env-default", ENV_DUMP_CHILD)?;
            spec.working_directory = PathBuf::from("sub/dir");
            spec.environment = vec![
                (
                    OsString::from("GANG_E2E_EXACT_ENV"),
                    OsString::from("marker"),
                ),
                (OsString::from("GANG_MEMORY_KB"), OsString::from("spoofed")),
                (OsString::from("GANG_CPU_COUNT"), OsString::from("spoofed")),
                (OsString::from("GANG_NETWORK"), OsString::from("spoofed")),
                (
                    OsString::from(SIDE_CHANNEL_FILE_ENV),
                    OsString::from("spoofed"),
                ),
            ];
            spec.platform
                .insert(property::MEMORY_KB.to_owned(), "2048".to_owned());
            spec.side_channel.cpu_weight = Some(CpuWeight::GATE);

            let (tx, rx) = kill_channel();
            let clock = SystemClock::new();
            let outcome = run_attempt(&spec, &clock, None, rx, tx, None).await?;
            assert_eq!(outcome.exit_code, 0);
            assert_eq!(outcome.kill, None);

            let CapturedOutput::Bytes(stdout) = outcome.stdout else {
                return Err("expected small stdout in memory".into());
            };
            let stdout = String::from_utf8(stdout)?;
            assert!(ENV_DUMP_CHILD.completed_in(&stdout), "{stdout}");

            let env_map = parse_env_dump(&stdout);
            let expected_cwd = canonical_work.join("env-default/work/sub/dir");
            let expected_tmp = canonical_work.join("env-default/tmp");
            let expected_sc = canonical_work.join(".side_channels/env-default/report");
            assert_eq!(
                env_map.get("PWD").map(String::as_str),
                expected_cwd.to_str()
            );
            assert_eq!(
                env_map.get("TMPDIR").map(String::as_str),
                expected_tmp.to_str()
            );
            assert_eq!(
                env_map.get("GANG_E2E_EXACT_ENV").map(String::as_str),
                Some("marker")
            );
            assert_eq!(env_map.get(MEMORY_KB_ENV).map(String::as_str), Some("2048"));
            assert_eq!(
                env_map.get(SIDE_CHANNEL_FILE_ENV).map(String::as_str),
                expected_sc.to_str()
            );
            // Absent reserved platform keys and ambient host keys MUST NOT exist.
            for forbidden in [
                CPU_COUNT_ENV,
                NETWORK_ENV,
                "HOME",
                "PATH",
                "LD_LIBRARY_PATH",
                "USER",
            ] {
                assert!(
                    !env_map.contains_key(forbidden),
                    "unexpected env key {forbidden}: {env_map:?}"
                );
            }
            // `<attempt>` must contain ONLY `["tmp", "work"]` (verdict.rs contract).
            let mut attempt_entries: Vec<String> =
                fs::read_dir(canonical_work.join("env-default"))?
                    .map(|entry| entry.map(|e| e.file_name().to_string_lossy().into_owned()))
                    .collect::<Result<_, _>>()?;
            attempt_entries.sort();
            assert_eq!(attempt_entries, vec!["tmp", "work"]);
            // Side-channel directory must be cleaned up on completion.
            assert!(!canonical_work.join(".side_channels/env-default").exists());

            // Case 2: client may override PWD and TMPDIR; cpu_count & network set when admitted.
            let mut override_spec = child_spec(&canonical_work, "env-override", ENV_DUMP_CHILD)?;
            override_spec.environment = vec![
                (OsString::from("PWD"), OsString::from("/custom/pwd")),
                (OsString::from("TMPDIR"), OsString::from("/custom/tmp")),
            ];
            override_spec
                .platform
                .insert(property::CPU_COUNT.to_owned(), "4".to_owned());
            override_spec
                .platform
                .insert(property::NETWORK.to_owned(), "requested".to_owned());
            let (tx, rx) = kill_channel();
            let outcome = run_attempt(&override_spec, &clock, None, rx, tx, None).await?;
            assert_eq!(outcome.exit_code, 0);
            let CapturedOutput::Bytes(stdout) = outcome.stdout else {
                return Err("expected small stdout in memory".into());
            };
            let stdout = String::from_utf8(stdout)?;
            assert!(stdout.contains("ENV:PWD=/custom/pwd\n"), "{stdout}");
            assert!(stdout.contains("ENV:TMPDIR=/custom/tmp\n"), "{stdout}");
            assert!(stdout.contains("ENV:GANG_CPU_COUNT=4\n"), "{stdout}");
            assert!(stdout.contains("ENV:GANG_NETWORK=requested\n"), "{stdout}");
            Ok(())
        })
    }

    #[test]
    fn timeout_kills_entire_process_group_including_sigterm_ignoring_descendants()
    -> Result<(), Box<dyn std::error::Error>> {
        run_gated(async {
            let work = tempfile::tempdir()?;
            let canonical_work = work.path().canonicalize()?;
            let pid_file = canonical_work.join("pids.txt");

            let mut spec = child_spec(&canonical_work, "timeout-group", GROUP_SLEEPER_CHILD)?;
            spec.environment = vec![
                (
                    OsString::from("PID_RECORD_FILE"),
                    pid_file.clone().into_os_string(),
                ),
                (OsString::from("IGNORE_SIGTERM"), OsString::from("1")),
            ];
            spec.timeout = Some(Duration::from_millis(350));
            spec.kill_grace = NonZeroDuration::from_millis(120);

            let (tx, rx) = kill_channel();
            let clock = SystemClock::new();
            let handle =
                tokio::spawn(async move { run_attempt(&spec, &clock, None, rx, tx, None).await });

            let (leader_pid, grandchild_pid) = wait_for_pids(&pid_file).await?;
            let outcome = handle.await??;
            assert_eq!(outcome.kill, Some(KillReason::Timeout));

            // Give the kernel a brief moment to finish tearing down the killed grandchild.
            for _ in 0..40 {
                if !process_alive(leader_pid) && !process_alive(grandchild_pid) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(!process_alive(leader_pid), "leader {leader_pid} survived");
            assert!(
                !process_alive(grandchild_pid),
                "grandchild {grandchild_pid} survived timeout kill"
            );
            assert!(!canonical_work.join(".side_channels/timeout-group").exists());
            Ok(())
        })
    }

    #[test]
    fn external_cancel_kills_process_group_and_classifies_cancelled()
    -> Result<(), Box<dyn std::error::Error>> {
        run_gated(async {
            let work = tempfile::tempdir()?;
            let canonical_work = work.path().canonicalize()?;
            let pid_file = canonical_work.join("cancel-pids.txt");

            let mut spec = child_spec(&canonical_work, "cancel-group", GROUP_SLEEPER_CHILD)?;
            spec.environment = vec![(
                OsString::from("PID_RECORD_FILE"),
                pid_file.clone().into_os_string(),
            )];
            spec.timeout = Some(Duration::from_secs(30));
            spec.kill_grace = NonZeroDuration::from_millis(100);

            let (tx, rx) = kill_channel();
            let external_tx = tx.clone();
            let clock = SystemClock::new();
            let handle =
                tokio::spawn(async move { run_attempt(&spec, &clock, None, rx, tx, None).await });

            let (leader_pid, grandchild_pid) = wait_for_pids(&pid_file).await?;
            assert!(external_tx.kill(KillReason::Cancelled));

            let outcome = handle.await??;
            assert_eq!(outcome.kill, Some(KillReason::Cancelled));
            let executed = outcome.to_executed_proto(&AttemptId::try_new("cancel-group")?);
            assert_eq!(
                executed.kill.as_ref().map(|k| k.reason),
                Some(KillReason::Cancelled as i32)
            );
            assert!(executed.started.is_some());
            assert!(executed.finished.is_some());

            for _ in 0..40 {
                if !process_alive(leader_pid) && !process_alive(grandchild_pid) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(!process_alive(leader_pid));
            assert!(!process_alive(grandchild_pid));
            Ok(())
        })
    }

    #[test]
    fn final_runner_report_keeps_oom_classification_when_reported_scope_is_gone()
    -> Result<(), Box<dyn std::error::Error>> {
        run_gated(async {
            let work = tempfile::tempdir()?;
            let canonical_work = work.path().canonicalize()?;
            let pool = ActionMemoryPool {
                cgroup: canonical_work.join("actions"),
                capacity: NonZeroBytes::gib(1),
                cleanup: gang_spi::CgroupCleanup::default(),
                removal_timeout: Duration::ZERO,
                removal_poll: NonZeroDuration::from_millis(1),
                task_scopes: None,
            };
            fs::create_dir(&pool.cgroup)?;
            let graveyard = Graveyard::open(
                &canonical_work,
                NonZeroUsize::MIN,
                Arc::new(GraveyardPending::new()),
                None,
                pool.cleanup,
            )
            .await?;
            let mut spec = child_spec(&canonical_work, "oom-report", REPORT_WRITER_CHILD)?;
            spec.environment.push((
                "TEST_ACTION_POOL".into(),
                pool.cgroup.clone().into_os_string(),
            ));
            let (tx, rx) = kill_channel();
            let outcome = run_attempt(
                &spec,
                &SystemClock::new(),
                None,
                rx,
                tx,
                Some((&graveyard, &pool)),
            )
            .await?;
            assert_eq!(outcome.kill, Some(KillReason::Memory));
            assert_eq!(outcome.usage.oom_kills, 1);
            assert_eq!(outcome.usage.peak_memory_bytes, Some(4096 * 1024));
            tokio::time::timeout(Duration::from_secs(2), graveyard.drain()).await?;
            assert!(fs::read_dir(pool.cgroup)?.next().is_none());
            Ok(())
        })
    }

    #[test]
    fn reported_action_exit_is_independent_of_wrapper_exit() -> gang_testkit::TestResult {
        run_gated(async {
            let report = ActionReport::new(ReportedAction::ActionExited { code: 75 }, None);
            let outcome = run_report_fixture(Some(report.encode()?)).await??;
            assert_eq!(outcome.exit_code, 75);
            Ok(())
        })
    }

    #[test]
    fn successful_pooled_attempt_requires_verified_scope() -> gang_testkit::TestResult {
        run_gated(async {
            let work = tempfile::tempdir()?;
            let root = work.path().canonicalize()?;
            let pool = ActionMemoryPool {
                cgroup: root.join("actions"),
                capacity: NonZeroBytes::gib(1),
                cleanup: gang_spi::CgroupCleanup::default(),
                removal_timeout: Duration::ZERO,
                removal_poll: NonZeroDuration::from_millis(1),
                task_scopes: None,
            };
            fs::create_dir(&pool.cgroup)?;
            let graveyard = Graveyard::open(
                &root,
                NonZeroUsize::MIN,
                Arc::new(GraveyardPending::new()),
                None,
                pool.cleanup,
            )
            .await?;
            let mut spec = child_spec(&root, "missing-scope", ACTION_REPORT_CHILD)?;
            let report = ActionReport::new(ReportedAction::ActionExited { code: 0 }, None);
            spec.environment.push((
                "TEST_ACTION_REPORT".into(),
                String::from_utf8(report.encode()?)?.into(),
            ));
            let (trigger, waiter) = kill_channel();
            let result = run_attempt(
                &spec,
                &SystemClock::new(),
                None,
                waiter,
                trigger,
                Some((&graveyard, &pool)),
            )
            .await;
            assert!(matches!(result, Err(RunnerError::UnverifiedScope)));
            Ok(())
        })
    }

    #[tokio::test]
    async fn pipes_are_collected_only_after_a_slow_scope_drain() -> gang_testkit::TestResult {
        use tokio::io::AsyncWriteExt as _;

        let clock = TestClock::default();
        let spool = tempfile::tempdir()?;
        // The write end belongs to a straggler that the scope drain is still waiting to exit.
        let (mut straggler, reader) = tokio::io::duplex(64);
        let pipes = WrapperPipes {
            stdout: capture_pipe(Some(reader), 1024, spool.path().join("stdout")),
            stderr: None,
        };
        let drain = async {
            // Six times the pipe's EOF cap.
            clock.sleep(POST_EXIT_PIPE_DRAIN_CAP * 6).await;
            straggler
                .write_all(b"late output")
                .await
                .expect("the pipe is open until the straggler exits");
            drop(straggler);
            Some(Ok(()))
        };
        let mut collected = pin!(collect_after_drain(drain, pipes, &clock));
        let (drained, stdout, stderr) = loop {
            if let std::task::Poll::Ready(done) = futures::poll!(collected.as_mut()) {
                break done;
            }
            clock.advance(Duration::from_millis(10));
            tokio::task::yield_now().await;
        };

        assert!(matches!(drained, Some(Ok(()))));
        assert_eq!(stdout?, CapturedOutput::Bytes(b"late output".to_vec()));
        assert_eq!(stderr?, CapturedOutput::default());
        Ok(())
    }

    #[test]
    fn retries_reported_setup_and_usage_failures() -> gang_testkit::TestResult {
        run_gated(async {
            let cause = "fixture failure".to_owned();
            let setup = ReportedAction::LimitsSetupFailed {
                cause: cause.clone(),
            };
            let usage = ReportedAction::UsageReadFailed {
                cause: cause.clone(),
            };
            let setup_result =
                run_report_fixture(Some(ActionReport::new(setup, None).encode()?)).await?;
            let usage_result =
                run_report_fixture(Some(ActionReport::new(usage, None).encode()?)).await?;
            assert!(
                matches!(setup_result, Err(RunnerError::LimitsSetup { cause: observed }) if observed == cause)
            );
            assert!(
                matches!(usage_result, Err(RunnerError::UsageRead { cause: observed }) if observed == cause)
            );
            Ok(())
        })
    }

    #[test]
    fn retries_a_missing_or_invalid_report() -> gang_testkit::TestResult {
        run_gated(async {
            for (report, kind) in [
                (None, io::ErrorKind::NotFound),
                (Some(b"{}".to_vec()), io::ErrorKind::InvalidData),
            ] {
                let result = run_report_fixture(report).await?;
                assert!(
                    matches!(result, Err(RunnerError::Io(error)) if error.source.kind() == kind)
                );
            }
            Ok(())
        })
    }

    async fn run_report_fixture(
        report: Option<Vec<u8>>,
    ) -> Result<Result<RunOutcome, RunnerError>, Box<dyn std::error::Error>> {
        let work = tempfile::tempdir()?;
        let canonical_work = work.path().canonicalize()?;
        let mut spec = child_spec(&canonical_work, "outcome", ACTION_REPORT_CHILD)?;
        if let Some(bytes) = report {
            spec.environment.push((
                "TEST_ACTION_REPORT".into(),
                String::from_utf8(bytes)?.into(),
            ));
        }
        let (trigger, waiter) = kill_channel();
        Ok(run_attempt(&spec, &SystemClock::new(), None, waiter, trigger, None).await)
    }

    #[ignore = "child test helper for final outcome publication"]
    #[test]
    fn action_report_child() -> gang_testkit::TestResult {
        if let Ok(contents) = std::env::var("TEST_ACTION_REPORT") {
            let path = std::env::var_os(SIDE_CHANNEL_FILE_ENV).ok_or("missing report path")?;
            fs::write(path, contents)?;
        }
        Ok(())
    }

    fn write_action_report(report: &ActionReport) -> gang_testkit::TestResult {
        let path = std::env::var_os(SIDE_CHANNEL_FILE_ENV).ok_or("missing report path")?;
        fs::write(path, report.encode()?)?;
        Ok(())
    }

    #[test]
    fn pressure_sampler_kills_running_process_and_reports_memory_kill_reason()
    -> Result<(), Box<dyn std::error::Error>> {
        run_gated(async {
            let work = tempfile::tempdir()?;
            let canonical_work = work.path().canonicalize()?;
            let pid_file = canonical_work.join("pressure-pids.txt");

            let probe = Arc::new(SyntheticPressureProbe {
                pool: Mutex::new(MemoryPoolSample {
                    psi_total_us: Some(0),
                    available_bytes: Some(1024),
                }),
            });
            let config = SamplingConfig {
                cpu: gang_config::CpuTuning::default(),
                physical_cpu_millicores: 4_000,
                memory: MemoryTuning {
                    enforcement: MemoryEnforcement::Pressure,
                    reserve: NonZeroBytes::mib(100),
                    pressure_stall_percent: Percent::from_percent(10),
                    pressure_poll_interval: NonZeroDuration::from_millis(50),
                    pressure_kill_after: NonZeroDuration::from_millis(100),
                    sample_interval: NonZeroDuration::from_millis(50),
                    ..MemoryTuning::default()
                },
                disk: DiskTuning {
                    enforcement: DiskEnforcement::None,
                    ..DiskTuning::default()
                },
                memory_pool: Some(PathBuf::from("/sys/fs/cgroup/actions")),
                work_directory: canonical_work.clone(),
                disk_per_instance_bytes: 1_000_000,
            };
            let mut sampler = WorkerSampler::new(config, SharedSyntheticProbe(Arc::clone(&probe)));
            let registry = sampler.registry();

            let mut spec = child_spec(&canonical_work, "psi-victim", GROUP_SLEEPER_CHILD)?;
            spec.environment = vec![(
                OsString::from("PID_RECORD_FILE"),
                pid_file.clone().into_os_string(),
            )];
            spec.reserved_memory_bytes = 64 * 1024 * 1024;
            spec.timeout = Some(Duration::from_secs(30));
            spec.kill_grace = NonZeroDuration::from_millis(100);

            let (tx, rx) = kill_channel();
            let runner_registry = registry.clone();
            let handle = tokio::spawn(async move {
                run_attempt(
                    &spec,
                    &SystemClock::new(),
                    Some(&runner_registry),
                    rx,
                    tx,
                    None,
                )
                .await
            });

            let (leader_pid, grandchild_pid) = wait_for_pids(&pid_file).await?;
            let test_clock = TestClock::default();
            // Drive 3 PSI polls (baseline + 2 sustained intervals = 100ms >= 100ms).
            *probe.pool.lock() = MemoryPoolSample {
                psi_total_us: Some(10_000),
                available_bytes: Some(1_024),
            };
            assert_eq!(sampler.poll_memory_pressure(test_clock.monotonic()), None);
            test_clock.advance(Duration::from_millis(50));
            *probe.pool.lock() = MemoryPoolSample {
                psi_total_us: Some(25_000),
                available_bytes: Some(1_024),
            };
            assert_eq!(sampler.poll_memory_pressure(test_clock.monotonic()), None);
            test_clock.advance(Duration::from_millis(50));
            *probe.pool.lock() = MemoryPoolSample {
                psi_total_us: Some(40_000),
                available_bytes: Some(1_024),
            };
            let killed = sampler.poll_memory_pressure(test_clock.monotonic());
            assert_eq!(killed, Some(AttemptId::try_new("psi-victim")?));

            let outcome = handle.await??;
            assert_eq!(outcome.kill, Some(KillReason::Memory));
            assert!(outcome.usage.sampled);
            assert_eq!(outcome.usage.peak_memory_bytes, Some(256 * 1024 * 1024));
            assert_eq!(outcome.usage.cpu_time, Some(Duration::from_millis(45)));
            assert!(registry.is_quiescence_settled());

            for _ in 0..40 {
                if !process_alive(leader_pid) && !process_alive(grandchild_pid) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(!process_alive(leader_pid));
            assert!(!process_alive(grandchild_pid));
            Ok(())
        })
    }

    #[test]
    fn parses_proc_stat_and_preserves_raw_tree_bytes() {
        assert_eq!(
            parse_proc_state_and_ppid("123 (foo (bar)) Z 42 123 123 0"),
            Some(('Z', 42))
        );
        // Validate non-UTF-8 raw OsStr bytes work in read-only tree encoding.
        let weird_source = PathBuf::from(OsStr::from_bytes(b"/cas/\xff/tree"));
        let weird_target = PathBuf::from(OsStr::from_bytes(b"work/sub\xfe"));
        let bytes = encode_read_only_trees(&[ReadOnlyBind {
            source: weird_source,
            target: weird_target,
        }])
        .expect("valid unix bytes");
        assert_eq!(bytes, b"/cas/\xff/tree\0work/sub\xfe\0");
    }
}
