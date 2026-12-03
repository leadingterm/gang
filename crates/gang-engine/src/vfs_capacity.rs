use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

use gang_config::{WorkerConfig, WorkerVfsConfig};
use gang_spi::{ActionTaskScopes, EXEC_RUNTIME_TASKS, JOIN_RUNTIME_TASKS};
use gang_types::{WorkerLifetime, property};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};

const TASKS_PER_ATTEMPT: usize =
    crate::VFS_SUPERVISOR_TASKS + EXEC_RUNTIME_TASKS + JOIN_RUNTIME_TASKS;

#[derive(Debug, thiserror::Error)]
pub(crate) enum TaskBudgetError {
    #[error("worker runtime must declare all scheduler threads")]
    Runtime,
    #[error("lazy task ceiling exceeds the supported range")]
    Overflow,
    #[error("worker is outside its prepared worker cgroup")]
    Scope,
    #[error("worker cgroup task ceiling does not cover the declared workload")]
    Ceiling,
    #[error("cannot enforce worker cgroup task ceiling")]
    Kernel(#[from] io::Error),
}

pub(crate) fn enforce_tasks(
    config: &WorkerConfig,
    scopes: &ActionTaskScopes,
    admissions: u32,
) -> Result<NonZeroUsize, TaskBudgetError> {
    let workers = config
        .runtime
        .worker_threads
        .ok_or(TaskBudgetError::Runtime)?;
    if tokio::runtime::Handle::current().metrics().num_workers() > workers.get() {
        return Err(TaskBudgetError::Runtime);
    }
    let ceiling = worker_ceiling(config, workers, admissions, scopes.worker_helpers)?;
    let member = gang_os::cgroup::of_process(std::process::id()).map_err(io::Error::other)?;
    if member.as_deref() != Some(scopes.worker_leaf.as_path()) {
        return Err(TaskBudgetError::Scope);
    }
    let current = std::fs::read_to_string(scopes.worker_leaf.join("pids.current"))?;
    if !current
        .trim()
        .parse::<u32>()
        .is_ok_and(|count| count <= ceiling.get())
    {
        return Err(TaskBudgetError::Ceiling);
    }
    let file = scopes.worker_leaf.join("pids.max");
    let mut limit = std::fs::OpenOptions::new().write(true).open(&file)?;
    std::io::Write::write_all(&mut limit, ceiling.to_string().as_bytes())?;
    validate_ceiling(&std::fs::read_to_string(file)?, ceiling)?;
    caller_tasks(ceiling, scopes.action_tasks)
}

fn validate_ceiling(installed: &str, expected: NonZeroU32) -> Result<(), TaskBudgetError> {
    if installed.trim().parse::<u32>() != Ok(expected.get()) {
        return Err(TaskBudgetError::Ceiling);
    }
    Ok(())
}

fn worker_ceiling(
    config: &WorkerConfig,
    workers: NonZeroUsize,
    admissions: u32,
    limits_helpers: usize,
) -> Result<NonZeroU32, TaskBudgetError> {
    (admissions as usize)
        .checked_mul(TASKS_PER_ATTEMPT)
        .and_then(|count| count.checked_add(1))
        .and_then(|count| count.checked_add(limits_helpers))
        .and_then(|count| count.checked_add(workers.get()))
        .and_then(|count| count.checked_add(config.runtime.max_blocking_threads.get()))
        .and_then(|count| count.checked_add(config.graveyard_workers.get()))
        .and_then(|count| u32::try_from(count).ok())
        .and_then(NonZeroU32::new)
        .ok_or(TaskBudgetError::Overflow)
}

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
}

impl LeaseSlots {
    pub(crate) fn new(
        soft_limit: Option<u64>,
        config: &WorkerVfsConfig,
        cpu_millicores: u64,
        lifetime: WorkerLifetime,
    ) -> io::Result<Self> {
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
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "lazy input trees require capacity for at least one attempt at its lease guarantee",
            ));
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
        })
    }

    pub(crate) fn stop_admitting(&self) {
        self.admissions.close();
    }
}

impl LeaseSlice {
    pub(crate) fn try_acquire(&self) -> Option<SemaphorePermit<'_>> {
        self.leases.try_acquire().ok()
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use gang_config::WorkerConfig;

    use super::*;

    #[test]
    fn caller_budget_counts_the_worker_guardian_and_probe_helpers() -> Result<(), TaskBudgetError> {
        let mut config = WorkerConfig::default();
        config.runtime.max_blocking_threads = NonZeroUsize::new(8).unwrap();
        config.graveyard_workers = NonZeroUsize::new(2).unwrap();
        let workers = NonZeroUsize::new(4).unwrap();
        let action = NonZeroU32::new(32).unwrap();
        let probe = worker_ceiling(&config, workers, 1, 3)?;
        assert_eq!(probe.get(), 1 + 4 + 8 + 2 + 3 + 6 + 2 + 1);
        let two_attempts = worker_ceiling(&config, workers, 2, 3)?;
        assert_eq!(two_attempts.get() - probe.get(), 6 + 2 + 1);
        assert_eq!(
            caller_tasks(two_attempts, action)?.get(),
            two_attempts.get() as usize + 32
        );

        let too_low = (probe.get() - 1).to_string();
        assert!(matches!(
            validate_ceiling(&too_low, probe),
            Err(TaskBudgetError::Ceiling)
        ));
        validate_ceiling(&format!("{probe}\n"), probe)?;
        Ok(())
    }

    #[test]
    fn greedy_attempt_at_cap_cannot_shrink_a_later_siblings_cap() -> io::Result<()> {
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
    fn descriptor_budget_caps_admission_and_preserves_single_use() -> io::Result<()> {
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
    fn default_slots_follow_cpu_and_descriptor_capacity() -> io::Result<()> {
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
