//! The guardian entrypoint: reap the action pool after the worker that started it dies.

use std::io::{self, Write};
use std::path::Path;
use std::process::ExitCode;

use gang_config::SandboxFile;
use gang_spi::{GUARD_READY, GUARD_RUNTIME_TASKS, PluginContext};

use crate::errors::Result;
use crate::plugins::{Limits, Plugins};

/// Loads the limits plugin and reaps the pool once the kernel reports that its worker has exited.
pub(crate) fn run(entrypoint: &Path, worker: u32, pool: &Path) -> Result<ExitCode> {
    if !entrypoint.is_absolute() {
        return Err(gang_exec::ExecError::EntrypointNotAbsolute {
            entrypoint: entrypoint.to_path_buf(),
        }
        .into());
    }
    let path = SandboxFile::<Plugins>::beside(entrypoint);
    let file = gang_exec::read_sandbox_file::<Plugins>(&path)?;
    if let Some(config) = file.limits {
        let exited = gang_os::ParentExit::watch(worker).map_err(gang_exec::ExecError::Watch)?;
        let context = PluginContext { config_path: &path };
        let limits = Limits::build(config, &context)
            .map_err(|error| gang_exec::ExecError::Limits(error.source))?;
        {
            let mut stdout = io::stdout().lock();
            let _ = stdout
                .write_all(&[GUARD_READY])
                .and_then(|()| stdout.flush());
        }
        tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(GUARD_RUNTIME_TASKS - 1)
            .enable_all()
            .build()
            .map_err(crate::errors::MainError::Runtime)?
            .block_on(gang_exec::guard(&limits, worker, pool, exited.exited()))?;
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::process::ExitCode;

    use gang_config::SandboxFile;

    use super::run;
    use crate::plugins::Plugins;

    /// A guardian with no configured limits has nothing to reap and never waits on stdin.
    #[test]
    fn no_limits_exits_without_waiting() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let entrypoint = dir.path().join("gang-guard");
        std::fs::write(
            SandboxFile::<Plugins>::beside(&entrypoint),
            "work_directory = \"/tmp\"\nselected = \"noop\"\n\n[sandbox.noop]\nenvironment = \"host:test\"\n",
        )?;
        assert_eq!(run(&entrypoint, 42, Path::new("/pool"))?, ExitCode::SUCCESS);
        Ok(())
    }
}
