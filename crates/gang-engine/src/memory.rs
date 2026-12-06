//! Proves at controller start that the declared memory budgets fit the process's memory limit.

use gang_config::{DeclaredMemory, MemoryBudgetError};
use gang_os::cgroup::MemoryLimitError;
use gang_types::{Bytes, NonZeroBytes};
use opentelemetry::global;
use opentelemetry::metrics::Meter;

/// Why the declared memory budgets could not be proven to fit the process's memory limit.
#[derive(Debug, thiserror::Error, gang_types::Fix)]
pub enum MemoryProofError {
    /// The process's own memory limit could not be read.
    #[error("cannot read the controller's memory limit")]
    #[fix(source)]
    Limit(#[source] MemoryLimitError),

    /// The declared budgets and the reserve exceed the limit.
    #[error(transparent)]
    #[fix(source)]
    Budget(#[from] MemoryBudgetError),
}

/// Proves that the declared budgets and the unbudgeted `reserve` fit the memory limit `limit` reads,
/// and publishes the `gang.memory.declared` and `gang.memory.limit` gauges. A process without a
/// memory limit has nothing to prove against. The caller supplies the reader, the process's own
/// cgroup limit in production (`gang_os::cgroup::memory_limit`), so that server start can be tested
/// against a fake cgroup.
///
/// # Errors
///
/// [`MemoryProofError::Limit`] when the limit cannot be read, and [`MemoryProofError::Budget`],
/// whose hint names the size to provide, when the declared budgets and the reserve exceed it.
pub fn prove_memory(
    declared: &DeclaredMemory,
    reserve: NonZeroBytes,
    limit: impl FnOnce() -> Result<Option<Bytes>, MemoryLimitError>,
) -> Result<(), MemoryProofError> {
    MemoryDeclaration {
        declared: *declared,
        reserve,
    }
    .prove(
        limit().map_err(MemoryProofError::Limit)?,
        &global::meter("gang.memory"),
    )
}

/// The memory budgets a controller declares and the reserve for what no budget covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MemoryDeclaration {
    pub(crate) declared: DeclaredMemory,
    pub(crate) reserve: NonZeroBytes,
}

impl MemoryDeclaration {
    /// Publishes the declared sum and the limit, and checks the sum plus the reserve against the
    /// limit. No limit, `memory.max` of `max` at every level, means nothing to prove against: that
    /// is logged and no limit gauge is published.
    pub(crate) fn prove(
        &self,
        limit: Option<Bytes>,
        meter: &Meter,
    ) -> Result<(), MemoryProofError> {
        let declared = self.declared.total().get();
        meter
            .u64_observable_gauge("gang.memory.declared")
            .with_unit("By")
            .with_callback(move |observer| observer.observe(declared, &[]))
            .build();
        let Some(limit) = limit else {
            tracing::info!(
                "the controller has no cgroup memory limit, so its declared memory budgets are not checked"
            );
            return Ok(());
        };
        let limit_bytes = limit.get();
        meter
            .u64_observable_gauge("gang.memory.limit")
            .with_unit("By")
            .with_callback(move |observer| observer.observe(limit_bytes, &[]))
            .build();
        Ok(self.declared.fit(self.reserve, limit)?)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use gang_testkit::TestResult;
    use gang_types::Fix as _;

    use super::*;
    use crate::probe::Probe;

    /// The production defaults: 3200 MiB of declared budgets and a 1536 MiB reserve.
    fn declaration() -> MemoryDeclaration {
        MemoryDeclaration {
            declared: DeclaredMemory {
                transport: Bytes::gib(1),
                inflight_blobs: Bytes::gib(1),
                history: Bytes::mib(512),
                retained_operations: Bytes::mib(384),
                plugins: Bytes::mib(256),
            },
            reserve: NonZeroBytes::mib(1536),
        }
    }

    /// The memory limit read from a cgroup tree whose task level, above the container, is
    /// `limit`, as ECS lays it out. The proof relies on the ECS container `memory` being set: in a
    /// private cgroup namespace `/proc/self/cgroup` reads `0::/` and the container's own
    /// `memory.max` is the only level the process can see, so a task without a container limit
    /// shows no limit at all (and the proof is skipped).
    fn found_in_tree(base: &Path, limit: &str) -> TestResult<Option<Bytes>> {
        let root = base.join("cgroup");
        let container = root.join("ecs/task/container");
        fs::create_dir_all(&container)?;
        fs::write(root.join("ecs/task/memory.max"), format!("{limit}\n"))?;
        fs::write(container.join("memory.max"), "max\n")?;
        Ok(gang_os::cgroup::memory_limit_in(&container, &root)?)
    }

    fn prove_limit(limit: &str, probe: &Probe) -> TestResult<Result<(), MemoryProofError>> {
        let base = tempfile::tempdir()?;
        let found = found_in_tree(base.path(), limit)?;
        Ok(declaration().prove(found, &probe.meter()))
    }

    #[test]
    fn a_task_limit_below_the_declared_budgets_and_reserve_is_rejected_with_a_hint() -> TestResult {
        let required = Bytes::mib(3200 + 1536).get();
        let error =
            prove_limit(&(required - 1).to_string(), &Probe::new())?.expect_err("one byte short");
        assert!(matches!(error, MemoryProofError::Budget(_)), "{error}");
        let hint = error.fix().expect("operator hint");
        assert!(hint.contains(&format!("{required}B")), "{hint}");
        Ok(())
    }

    #[test]
    fn the_production_task_limit_and_the_exact_requirement_prove_the_defaults() -> TestResult {
        for limit in [Bytes::mib(6848), Bytes::mib(3200 + 1536)] {
            let proved = prove_limit(&limit.get().to_string(), &Probe::new())?;
            assert!(proved.is_ok(), "{limit:?}: {proved:?}");
        }
        Ok(())
    }

    #[test]
    fn a_container_without_a_limit_has_nothing_to_prove_and_publishes_no_limit_gauge() -> TestResult
    {
        let probe = Probe::new();
        let base = tempfile::tempdir()?;
        assert_eq!(found_in_tree(base.path(), "max")?, None);
        assert!(prove_limit("max", &probe)?.is_ok());
        probe.collect();
        assert_eq!(
            probe.gauge("gang.memory.declared"),
            Some(Bytes::mib(3200).get())
        );
        assert_eq!(probe.gauge("gang.memory.limit"), None);
        Ok(())
    }

    #[test]
    fn both_gauges_are_exported_in_every_delta_interval() -> TestResult {
        let probe = Probe::new();
        assert!(prove_limit(&Bytes::mib(6848).get().to_string(), &probe)?.is_ok());
        for _ in 0..3 {
            probe.collect();
            assert_eq!(
                probe.gauge("gang.memory.declared"),
                Some(Bytes::mib(3200).get())
            );
            assert_eq!(
                probe.gauge("gang.memory.limit"),
                Some(Bytes::mib(6848).get())
            );
        }
        Ok(())
    }
}
