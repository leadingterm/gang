//! The controller memory a configuration budgets, proven against the process's memory limit.

use gang_types::{Bytes, NonZeroBytes};

use crate::MemoryBudgetError;

/// Every memory budget a controller configuration declares, by owner. The only list of them:
/// a new budget joins [`DeclaredMemory::total`] or it is unproven.
///
/// Structures bounded by a count rather than by bytes (build observations, existence entries,
/// connection state) are not listed; `[server] unbudgeted_memory_reserve` covers them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredMemory {
    /// `[server.http2] transport_memory_budget`: receive windows of both listeners.
    pub transport: Bytes,
    /// `[server] max_inflight_blob_bytes`: cache payloads in flight.
    pub inflight_blobs: Bytes,
    /// `[actions] history_memory_budget`: resource history. Zero for the `cache_proxy` role,
    /// which runs no scheduler.
    pub history: Bytes,
    /// `[actions] retained_operations_memory_budget`: retained operation results. Zero for the
    /// `cache_proxy` role.
    pub retained_operations: Bytes,
    /// What the selected provisioner, cache, signer and database plugins declare.
    pub plugins: Bytes,
}

impl DeclaredMemory {
    /// The sum of every declared budget, saturating.
    #[must_use]
    pub const fn total(&self) -> Bytes {
        self.transport
            .saturating_add(self.inflight_blobs)
            .saturating_add(self.history)
            .saturating_add(self.retained_operations)
            .saturating_add(self.plugins)
    }

    /// Checks that the declared budgets and the unbudgeted `reserve` fit in `limit`.
    ///
    /// # Errors
    ///
    /// Returns [`MemoryBudgetError::Exceeds`] when they do not.
    pub fn fit(&self, reserve: NonZeroBytes, limit: Bytes) -> Result<(), MemoryBudgetError> {
        let declared = self.total();
        let required = declared.saturating_add(reserve.get());
        if required.get() <= limit.get() {
            return Ok(());
        }
        Err(MemoryBudgetError::Exceeds {
            declared: declared.get(),
            reserve: reserve.as_u64(),
            required: required.get(),
            limit: limit.get(),
        })
    }
}

#[cfg(test)]
mod tests {
    use gang_types::Fix as _;

    use super::*;

    const GIB: u64 = 1 << 30;

    fn declared() -> DeclaredMemory {
        DeclaredMemory {
            transport: Bytes::gib(1),
            inflight_blobs: Bytes::gib(1),
            history: Bytes::mib(512),
            retained_operations: Bytes::mib(384),
            plugins: Bytes::mib(256),
        }
    }

    #[test]
    fn the_total_sums_every_declared_budget() {
        assert_eq!(declared().total(), Bytes::mib(3200));
        assert_eq!(
            DeclaredMemory {
                transport: Bytes::new(u64::MAX),
                ..declared()
            }
            .total(),
            Bytes::new(u64::MAX)
        );
    }

    #[test]
    fn declared_budgets_and_the_reserve_must_fit_the_limit() {
        let reserve = NonZeroBytes::mib(1536);
        let required = Bytes::mib(3200 + 1536);
        assert_eq!(declared().fit(reserve, required), Ok(()));
        let error = declared()
            .fit(reserve, Bytes::new(required.get() - 1))
            .expect_err("one byte short");
        assert_eq!(
            error,
            MemoryBudgetError::Exceeds {
                declared: Bytes::mib(3200).get(),
                reserve: Bytes::mib(1536).get(),
                required: required.get(),
                limit: required.get() - 1,
            }
        );
        let hint = error.fix().expect("operator hint");
        assert!(hint.contains(&format!("{}B", required.get())), "{hint}");
        assert!(hint.contains("transport_memory_budget"), "{hint}");
    }

    #[test]
    fn the_production_task_fits_with_the_default_reserve() {
        let limit = Bytes::mib(6848);
        assert_eq!(declared().fit(NonZeroBytes::mib(1536), limit), Ok(()));
        assert!(
            declared()
                .fit(
                    NonZeroBytes::new(Bytes::new(4 * GIB)).expect("nonzero"),
                    limit
                )
                .is_err()
        );
    }
}
