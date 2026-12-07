//! Synchronous entry point into a multi-threaded tokio runtime.

use gang_config::WorkerRuntimeConfig;
use tokio::runtime::Builder;

use crate::errors::{MainError, Result};

/// Runs `future` to completion on a fresh multi-threaded runtime with all drivers enabled;
/// its error converts into `MainError`.
pub(crate) fn block_on<T, E>(future: impl Future<Output = std::result::Result<T, E>>) -> Result<T>
where
    MainError: From<E>,
{
    run(&mut Builder::new_multi_thread(), future)
}

/// Runs `future` to completion on a current-thread runtime, which costs no worker threads, and
/// leaves without waiting for blocking tasks still running. For the credential helper: its wait
/// for a detached refresh is a blocking task, and giving up on it must not hold up the helper's
/// exit.
pub(crate) fn block_on_helper<T, E>(
    future: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T>
where
    MainError: From<E>,
{
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(MainError::Runtime)?;
    let outcome = runtime.block_on(future);
    runtime.shutdown_background();
    Ok(outcome?)
}

pub(crate) fn block_on_worker<T, E>(
    config: WorkerRuntimeConfig,
    future: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T>
where
    MainError: From<E>,
{
    let mut builder = Builder::new_multi_thread();
    if let Some(threads) = config.worker_threads {
        builder.worker_threads(threads.get());
    }
    builder.max_blocking_threads(config.max_blocking_threads.get());
    run(&mut builder, future)
}

fn run<T, E>(
    builder: &mut Builder,
    future: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T>
where
    MainError: From<E>,
{
    let runtime = builder.enable_all().build().map_err(MainError::Runtime)?;
    Ok(runtime.block_on(future)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_on_returns_future_output() {
        let value = block_on(async { Ok::<_, MainError>(7_u32) }).expect("runtime builds");
        assert_eq!(value, 7);
    }

    #[test]
    fn block_on_converts_the_futures_error() {
        let result: Result<()> = block_on(async { Err::<(), _>(MainError::NoServer) });
        assert!(matches!(result, Err(MainError::NoServer)));
    }
}
