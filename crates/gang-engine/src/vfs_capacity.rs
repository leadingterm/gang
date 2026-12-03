use std::io;
use std::num::NonZeroU32;
use std::sync::Arc;

use gang_config::WorkerVfsConfig;
use gang_types::{WorkerLifetime, property};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};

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
