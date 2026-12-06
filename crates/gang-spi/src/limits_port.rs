//! Action limits: the platform properties an action requests and the environment variables the worker exports them to.

use std::fmt;
use std::num::{NonZeroU16, NonZeroU32};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use gang_types::{
    BoundedDuration, Bytes, CpuWeight, NANOS_PER_MILLI, NonZeroBytes, NonZeroDuration,
};
use serde::{Deserialize, Serialize};

use crate::{PortError, port};

/// The environment variable the worker configuration exports the action's `cpu_count` property to, read by `gang exec`.
/// Unset or empty means not requested.
pub const CPU_COUNT_ENV: &str = "GANG_CPU_COUNT";

/// The environment variable the worker configuration exports the action's `memory_kb` property to, read by `gang exec`.
/// Unset or empty means not requested.
pub const MEMORY_KB_ENV: &str = "GANG_MEMORY_KB";

/// Worker-provided side-channel path, withheld from the action.
pub const SIDE_CHANNEL_FILE_ENV: &str = "GANG_SIDE_CHANNEL_FILE";

/// The worker's action pool path, in the protected attempt side channel.
pub const CGROUP_POOL_FILE: &str = "cgroup_pool";

/// Stable delegated cgroup root under which action pools live, including for host egress policy.
pub const ACTION_CGROUP_ROOT: &str = "actions";

/// Prefix of a pool owned by one worker incarnation under the action root.
pub const ACTION_POOL_PREFIX: &str = "actions-";

/// The argv0 basename for the worker's cgroup guardian.
pub const GUARD_LINK_NAME: &str = "gang-guard";

/// The guardian writes this byte after it can observe worker death.
pub const GUARD_READY: u8 = 1;

/// Maximum tasks in one worker guardian, including the blocking pidfd wait.
pub const GUARD_RUNTIME_TASKS: usize = 2;

/// Maximum tasks in one action wrapper, including its blocking resolver.
pub const EXEC_RUNTIME_TASKS: usize = 2;

/// Tasks created by the launcher before it joins the action cgroup.
pub const JOIN_RUNTIME_TASKS: usize = 1;

/// The name of the link to the `gang` binary, beside `gang exec`'s entrypoint and sandbox file,
/// through which a command starts inside an action's limits scope:
/// `gang-join <scope> <program> [<argument>...]` joins the scope, then executes the program in
/// place, so the program's first instruction already runs under the scope's limits.
pub const JOIN_LINK_NAME: &str = "gang-join";

/// One action's limits scope, as [`ActionLimitsPort::enter`] created it.
#[gang_macros::settings]
pub trait ActionScope: std::fmt::Debug + Send {
    /// The command prefix that starts a process inside this scope: that process and everything
    /// it starts run under the scope's limits from their first instruction.
    fn launcher(&self) -> &[std::ffi::OsString];
    /// Absolute cgroup path for exact memory accounting, when available.
    fn memory_cgroup(&self) -> Option<std::path::PathBuf>;
}

/// Kernel limits for one action. Optional: with no limits plugin an action runs unconfined.
#[port]
pub trait ActionLimitsPort: Send + Sync {
    /// What one action's limits scope holds between `enter` and `leave`: the plugin's own state,
    /// handed back to the plugin that created it, and the launcher into the scope.
    type Scope: ActionScope;

    /// Called once by `gang worker` before it takes actions: moves the worker into its own leaf
    /// scope and makes the scope that holds the actions' scopes ready.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the scopes cannot be prepared, the subtree is not delegated, or the kernel lacks a required interface file.
    async fn prepare(
        &self,
        reserve: gang_types::Bytes,
    ) -> Result<Option<ActionMemoryPool>, PortError>;

    /// Creates a scope for one action and applies `limits` to it. The caller never enters the
    /// scope: the sandbox starts its first process through the scope's
    /// [`ActionScope::launcher`], so the kernel killing the scope (for example on an
    /// out-of-memory event) can never end the caller. When using `pool`, `publish` must succeed
    /// before the scope is made: after publication the worker owns teardown, even if `enter`
    /// fails or the wrapper dies.
    ///
    /// # Errors
    ///
    /// [`PortError`] when the scope cannot be published, created or limited.
    async fn enter(
        &self,
        limits: &ActionLimits,
        pool: Option<&std::path::Path>,
        publish: impl FnOnce(&std::path::Path) -> std::io::Result<()> + Send,
    ) -> Result<Self::Scope, PortError>;

    /// Reads what the action used. The worker reaps the scope after the wrapper exits.
    ///
    /// # Errors
    ///
    /// [`PortError`] when usage cannot be read.
    async fn leave(&self, scope: Self::Scope) -> Result<ActionUsage, PortError>;

    /// Kills and removes `pool` after the guardian has observed its owner `worker` exit.
    /// A missing pool is already reclaimed. The wait is bounded by the removal timeout.
    ///
    /// # Errors
    ///
    /// [`PortError`] when a scope cannot be read, killed, or removed, or processes remain after the wait.
    async fn reap_worker(&self, worker: u32, pool: &std::path::Path) -> Result<(), PortError>;
}

/// The worker-wide kernel memory backstop for action scopes.
#[derive(Debug, Clone)]
pub struct ActionMemoryPool {
    /// Absolute path to the action pool cgroup.
    pub cgroup: PathBuf,
    /// Actual kernel-enforced capacity after page rounding.
    pub capacity: NonZeroBytes,
    /// Policy for reclaiming action scopes that did not drain before completion.
    pub cleanup: CgroupCleanup,
    /// Maximum time to wait for a killed action scope to empty before the attempt is retried
    /// and the scope is left to the graveyard.
    pub removal_timeout: Duration,
    /// Delay between synchronous removal probes.
    pub removal_poll: NonZeroDuration,
    /// Process scopes, when the limits adapter actually installs `pids.max` on action scopes.
    pub task_scopes: Option<ActionTaskScopes>,
}

/// The two cgroup scopes whose tasks can access one action mount.
#[derive(Clone)]
pub struct ActionTaskScopes {
    /// Its fixed task allowance for helpers owned by the limits adapter.
    pub worker_helpers: usize,
    /// The enforced task ceiling on each action cgroup.
    pub action_tasks: NonZeroU32,
    enforce: Arc<EnforceWorkerTasks>,
}

type EnforceWorkerTasks = dyn Fn(NonZeroU32) -> Result<(), PortError> + Send + Sync;

impl ActionTaskScopes {
    /// Publishes the action ceiling and the adapter that owns the worker ceiling.
    pub fn new(
        worker_helpers: usize,
        action_tasks: NonZeroU32,
        enforce: impl Fn(NonZeroU32) -> Result<(), PortError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            worker_helpers,
            action_tasks,
            enforce: Arc::new(enforce),
        }
    }

    /// Validates and installs the task ceiling on the calling worker.
    ///
    /// # Errors
    /// Returns the limits adapter's error if it cannot enforce the ceiling.
    pub fn enforce_worker_tasks(&self, ceiling: NonZeroU32) -> Result<(), PortError> {
        (self.enforce)(ceiling)
    }
}

impl fmt::Debug for ActionTaskScopes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActionTaskScopes")
            .field("worker_helpers", &self.worker_helpers)
            .field("action_tasks", &self.action_tasks)
            .finish_non_exhaustive()
    }
}

/// Delay between cgroup reclaim attempts, in whole milliseconds from 1 ms to 60 s.
pub type CgroupRetryInterval = BoundedDuration<NANOS_PER_MILLI, 1, 60_000>;

/// Worker policy for deferred reclamation of action scopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, gang_types::WorkerReads)]
#[serde(default, deny_unknown_fields)]
pub struct CgroupCleanup {
    /// Delay between retries. Defaults to 250ms.
    #[worker_reads(worker)]
    pub retry_interval: CgroupRetryInterval,
    /// Retries after the initial removal attempt. Defaults to 40; zero disables retries.
    #[worker_reads(worker)]
    pub max_retries: u16,
    /// Distinct exhausted scopes still present before the worker cordons. Defaults to four.
    #[worker_reads(worker)]
    pub cordon_limit: NonZeroU16,
}

const DEFAULT_CGROUP_CORDON_LIMIT: NonZeroU16 = NonZeroU16::MIN.saturating_add(3);

impl Default for CgroupCleanup {
    fn default() -> Self {
        Self {
            retry_interval: CgroupRetryInterval::from_units(250),
            max_retries: 40,
            cordon_limit: DEFAULT_CGROUP_CORDON_LIMIT,
        }
    }
}

/// What an action reserves. `None`: the action did not request it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ActionLimits {
    /// The number of CPUs the action reserves.
    pub cpu_count: Option<NonZeroU32>,
    /// The memory the action reserves; `None` when it asked for none.
    pub memory: Option<NonZeroBytes>,
    /// The `cgroup` v2 `cpu.weight` share for the action's scope; `None` leaves the parent's
    /// default.
    pub cpu_weight: Option<CpuWeight>,
}

/// What an action used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionUsage {
    /// The highest memory the action held at once, if the kernel exposes it.
    pub peak_memory: Option<Bytes>,
    /// The CPU time the action consumed.
    pub cpu_time: Duration,
    /// Processes killed by any kernel OOM killer in this scope or its descendants, as counted
    /// by the hierarchical `oom_kill` entry of the scope's `memory.events`, when available.
    pub oom_kills: Option<u64>,
}
