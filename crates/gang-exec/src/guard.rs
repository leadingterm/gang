//! Reaps a worker incarnation's pool after that worker dies.

use std::io;
use std::path::Path;

use gang_spi::ActionLimitsPort;

use crate::ExecError;

/// Waits for the worker to die before removing its pool. Until then attempt cleanup belongs to
/// the worker alone, even if an action's wrapper exits or is killed.
///
/// # Errors
///
/// [`ExecError::Watch`] when the exit cannot be observed, and [`ExecError::Reap`] if abandoned
/// scopes cannot be removed.
pub async fn guard<L: ActionLimitsPort>(
    limits: &L,
    worker: u32,
    pool: &Path,
    exited: impl Future<Output = io::Result<()>>,
) -> Result<(), ExecError> {
    exited.await.map_err(ExecError::Watch)?;
    limits
        .reap_worker(worker, pool)
        .await
        .map_err(ExecError::Reap)
}
