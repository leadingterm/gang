use std::num::NonZeroU32;
#[cfg(any(target_os = "linux", test))]
use std::num::NonZeroUsize;
use std::sync::Arc;

#[cfg(target_os = "linux")]
use gang_config::WorkerConfig;
use gang_config::WorkerVfsConfig;
#[cfg(target_os = "linux")]
use gang_spi::{ActionTaskScopes, EXEC_RUNTIME_TASKS, JOIN_RUNTIME_TASKS};
use gang_types::{WorkerLifetime, property};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};

#[cfg(target_os = "linux")]
const TASKS_PER_ATTEMPT: usize =
    crate::VFS_SUPERVISOR_TASKS + EXEC_RUNTIME_TASKS + JOIN_RUNTIME_TASKS;
#[cfg(target_os = "linux")]
const WORKER_MAIN_TASK: usize = 1;

/// Why a lazy worker could not enforce its declared task budget.
#[derive(Debug, thiserror::Error)]
#[cfg(target_os = "linux")]
pub enum TaskBudgetError {
    /// The runtime has no declared scheduler thread count.
    #[error("worker runtime must declare all scheduler threads")]
    RuntimeUndeclared,
    /// More scheduler threads exist than the runtime declared.
    #[error("worker runtime has {actual} scheduler threads but declares only {declared}")]
    SchedulerThreads {
        /// Count observed from the runtime.
        actual: usize,
        /// Configured maximum scheduler thread count.
        declared: NonZeroUsize,
    },
    /// Task budget arithmetic exceeds the kernel interface.
    #[error("lazy task ceiling exceeds the supported range")]
    Overflow,
    /// The configured limits adapter could not install the ceiling.
    #[error("cannot enforce worker cgroup task ceiling")]
    Enforce(#[source] gang_spi::PortError),
}

/// The descriptor budget cannot guarantee one admission at the configured lease floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("lazy input trees require capacity for at least one attempt at its lease guarantee")]
pub struct LeaseBudgetError;

#[cfg(target_os = "linux")]
pub(crate) fn enforce_tasks(
    config: &WorkerConfig,
    scopes: &ActionTaskScopes,
    admissions: u32,
    dedicated_tasks: usize,
) -> Result<NonZeroUsize, TaskBudgetError> {
    let workers = declared_workers(
        config.runtime.worker_threads,
        tokio::runtime::Handle::current().metrics().num_workers(),
    )?;
    let ceiling = worker_ceiling(
        config,
        workers,
        admissions,
        scopes.worker_helpers,
        dedicated_tasks,
    )?;
    scopes
        .enforce_worker_tasks(ceiling)
        .map_err(TaskBudgetError::Enforce)?;
    caller_tasks(ceiling, scopes.action_tasks)
}

#[cfg(target_os = "linux")]
fn declared_workers(
    declared: Option<NonZeroUsize>,
    actual: usize,
) -> Result<NonZeroUsize, TaskBudgetError> {
    let declared = declared.ok_or(TaskBudgetError::RuntimeUndeclared)?;
    if actual > declared.get() {
        return Err(TaskBudgetError::SchedulerThreads { declared, actual });
    }
    Ok(declared)
}

#[cfg(target_os = "linux")]
fn worker_ceiling(
    config: &WorkerConfig,
    workers: NonZeroUsize,
    admissions: u32,
    limits_helpers: usize,
    dedicated_tasks: usize,
) -> Result<NonZeroU32, TaskBudgetError> {
    (admissions as usize)
        .checked_mul(TASKS_PER_ATTEMPT)
        .and_then(|count| count.checked_add(WORKER_MAIN_TASK))
        .and_then(|count| count.checked_add(dedicated_tasks))
        .and_then(|count| count.checked_add(limits_helpers))
        .and_then(|count| count.checked_add(workers.get()))
        .and_then(|count| count.checked_add(config.runtime.max_blocking_threads.get()))
        .and_then(|count| count.checked_add(config.graveyard_workers.get()))
        .and_then(|count| u32::try_from(count).ok())
        .and_then(NonZeroU32::new)
        .ok_or(TaskBudgetError::Overflow)
}

#[cfg(target_os = "linux")]
fn caller_tasks(worker: NonZeroU32, action: NonZeroU32) -> Result<NonZeroUsize, TaskBudgetError> {
    (worker.get() as usize)
        .checked_add(action.get() as usize)
        .and_then(NonZeroUsize::new)
        .ok_or(TaskBudgetError::Overflow)
}

pub(crate) struct LeaseSlots {
    admissions: Arc<Semaphore>,
    max_inflight: u32,
    per_attempt: usize,
}

pub(crate) struct LeaseSlice {
    leases: Semaphore,
    _admission: OwnedSemaphorePermit,
    #[cfg(target_os = "linux")]
    pub(crate) retiring_helpers: std::sync::atomic::AtomicUsize,
}

impl LeaseSlots {
    pub(crate) fn new(
        soft_limit: Option<u64>,
        config: &WorkerVfsConfig,
        cpu_millicores: u64,
        lifetime: WorkerLifetime,
    ) -> Result<Self, LeaseBudgetError> {
        let descriptors_per_lease = config.descriptors_per_lease.get();
        let descriptor_budget = soft_limit.map_or(u64::MAX, |limit| {
            limit.saturating_sub(config.reserved_descriptors) / descriptors_per_lease
        });
        let total = usize::try_from(descriptor_budget)
            .unwrap_or(usize::MAX)
            .min(config.max_leases.get())
            .min(Semaphore::MAX_PERMITS);
        let requested = if lifetime == WorkerLifetime::SingleUse {
            1
        } else {
            config.max_inflight.map_or_else(
                || {
                    u32::try_from(cpu_millicores / property::MILLICORES_PER_CORE)
                        .unwrap_or(u32::MAX)
                },
                NonZeroU32::get,
            )
        };
        let count = (total / config.guaranteed_leases.get()).min(requested as usize);
        if count == 0 {
            return Err(LeaseBudgetError);
        }
        Ok(Self {
            admissions: Arc::new(Semaphore::new(count)),
            max_inflight: u32::try_from(count).unwrap_or(requested),
            per_attempt: total / count,
        })
    }

    pub(crate) const fn max_inflight(&self) -> u32 {
        self.max_inflight
    }

    pub(crate) fn admit(&self) -> Option<LeaseSlice> {
        let admission = Arc::clone(&self.admissions).try_acquire_owned().ok()?;
        Some(LeaseSlice {
            leases: Semaphore::new(self.per_attempt),
            _admission: admission,
            #[cfg(target_os = "linux")]
            retiring_helpers: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}

impl LeaseSlice {
    pub(crate) fn try_acquire(&self) -> Option<SemaphorePermit<'_>> {
        self.leases.try_acquire().ok()
    }
}

#[cfg(test)]
mod tests {
    use gang_config::WorkerConfig;

    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn caller_budget_counts_the_worker_guardian_and_probe_helpers() -> Result<(), TaskBudgetError> {
        let mut config = WorkerConfig::default();
        config.runtime.max_blocking_threads = NonZeroUsize::new(8).unwrap();
        config.graveyard_workers = NonZeroUsize::new(2).unwrap();
        let workers = NonZeroUsize::new(4).unwrap();
        let action = NonZeroU32::new(32).unwrap();
        let probe = worker_ceiling(&config, workers, 1, 3, 1)?;
        assert_eq!(probe.get(), 1 + 1 + 4 + 8 + 2 + 3 + 6 + 2 + 1);
        let two_attempts = worker_ceiling(&config, workers, 2, 3, 1)?;
        assert_eq!(two_attempts.get() - probe.get(), 6 + 2 + 1);
        assert_eq!(
            caller_tasks(two_attempts, action)?.get(),
            two_attempts.get() as usize + 32
        );

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn runtime_cannot_exceed_declared_scheduler_threads() {
        let workers = NonZeroUsize::new(4).unwrap();
        assert!(matches!(
            declared_workers(Some(workers), 5),
            Err(TaskBudgetError::SchedulerThreads { actual: 5, declared }) if declared == workers
        ));
        assert_eq!(declared_workers(Some(workers), 4).unwrap(), workers);
    }

    #[test]
    fn greedy_attempt_at_cap_cannot_shrink_a_later_siblings_cap() -> Result<(), LeaseBudgetError> {
        let config = WorkerVfsConfig::default();
        let slots = LeaseSlots::new(Some(64 + 65 * 8), &config, 2_000, WorkerLifetime::LongLived)?;
        assert_eq!(slots.max_inflight(), 2);
        let greedy = slots.admit().unwrap();
        let mut held = (0..32)
            .map(|_| greedy.try_acquire().unwrap())
            .collect::<Vec<_>>();
        assert!(greedy.try_acquire().is_none());

        let sibling = slots.admit().unwrap();
        let sibling_leases = (0..32)
            .map(|_| sibling.try_acquire().unwrap())
            .collect::<Vec<_>>();
        assert!(sibling.try_acquire().is_none());
        assert!(slots.admit().is_none());
        drop(held.pop());
        held.push(greedy.try_acquire().unwrap());
        assert!(greedy.try_acquire().is_none());
        drop(sibling_leases);
        drop(sibling);
        assert!(slots.admit().is_some());
        Ok(())
    }

    #[test]
    fn descriptor_budget_caps_admission_and_preserves_single_use() -> Result<(), LeaseBudgetError> {
        let config = WorkerVfsConfig {
            guaranteed_leases: NonZeroUsize::MIN,
            ..WorkerVfsConfig::default()
        };
        let slots =
            |limit| LeaseSlots::new(Some(limit), &config, 64_000, WorkerLifetime::LongLived);
        assert!(slots(71).is_err());
        let limited = slots(72)?;
        assert_eq!(limited.max_inflight(), 1);
        let attempt = limited.admit().unwrap();
        let _lease = attempt.try_acquire().unwrap();
        assert!(attempt.try_acquire().is_none());
        assert!(limited.admit().is_none());

        let config = WorkerVfsConfig {
            max_leases: NonZeroUsize::new(65).unwrap(),
            ..config
        };
        let single_use = LeaseSlots::new(None, &config, 64_000, WorkerLifetime::SingleUse)?;
        assert_eq!(single_use.max_inflight(), 1);
        let attempt = single_use.admit().unwrap();
        let leases = (0..config.max_leases.get())
            .map(|_| attempt.try_acquire().unwrap())
            .collect::<Vec<_>>();
        assert!(attempt.try_acquire().is_none());
        drop(leases);
        drop(attempt);
        assert!(single_use.admit().is_some());
        Ok(())
    }

    #[test]
    fn default_slots_follow_cpu_and_descriptor_capacity() -> Result<(), LeaseBudgetError> {
        let worker = WorkerConfig::default();
        let soft_limit = u64::try_from(worker.max_open_files.get()).unwrap();
        let slots = |config, limit, cpu| {
            LeaseSlots::new(Some(limit), config, cpu, WorkerLifetime::LongLived)
        };
        assert_eq!(slots(&worker.vfs, soft_limit, 64_999)?.max_inflight(), 64);
        assert_eq!(slots(&worker.vfs, soft_limit, 256_000)?.max_inflight(), 191);
        assert_eq!(slots(&worker.vfs, 64 + 48 * 8, 64_000)?.max_inflight(), 3);
        assert!(slots(&worker.vfs, 64 + 15 * 8, 64_000).is_err());
        let explicit = WorkerVfsConfig {
            max_inflight: NonZeroU32::new(5),
            ..worker.vfs
        };
        assert_eq!(slots(&explicit, soft_limit, 64_000)?.max_inflight(), 5);
        assert_eq!(slots(&explicit, 64 + 48 * 8, 64_000)?.max_inflight(), 3);
        Ok(())
    }
}
