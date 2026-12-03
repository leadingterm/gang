//! The public `[limits.cgroup]` plugin.

use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use gang_clock::SystemClock;
use gang_spi::{
    ActionLimits, ActionLimitsPort, ActionMemoryPool, ActionUsage, GUARD_LINK_NAME, GUARD_READY,
    Plugin, PluginContext, PortError,
};

use gang_types::Bytes;
use rustix::event::{PollFd, PollFlags, Timespec, poll};

use crate::config::CgroupConfig;
use crate::controller::{CgroupScope, Controller};
use crate::errors::CgroupError;
use crate::fs::Kernel;

/// The guardian runtime and the dedicated thread that reaps it.
pub(crate) const GUARDIAN_TASKS: usize = gang_spi::GUARD_RUNTIME_TASKS + 1;

/// The `[limits.cgroup]` plugin. Runs every action in its own cgroup v2 scope
/// (memory, CPU, pids) under the worker's delegated subtree. Linux only.
#[derive(Debug)]
pub struct Cgroup {
    controller: Controller<Kernel, SystemClock>,
    guard: PathBuf,
    guard_timeout: Duration,
}

impl Plugin for Cgroup {
    type Config = CgroupConfig;

    /// Builds the controller over the real kernel cgroup filesystem. Nothing is created or moved
    /// until the worker prepares. The `gang-join` and `gang-guard` links sit beside `config_path`,
    /// the rendered sandbox file.
    fn build(config: Self::Config, context: &PluginContext<'_>) -> Result<Self, PortError> {
        let root = config.cgroup_root.as_path().to_path_buf();
        let join = context.config_path.with_file_name(gang_spi::JOIN_LINK_NAME);
        let guard_timeout = config.guardian_ready_timeout.get();
        Ok(Self {
            controller: Controller::new(
                Arc::new(Kernel::new(root)),
                SystemClock::new(),
                config,
                join,
            ),
            guard: context.config_path.with_file_name(GUARD_LINK_NAME),
            guard_timeout,
        })
    }
}

/// `enter` and `leave` run in the `gang exec` process, which stays in the worker's leaf cgroup:
/// the sandbox's processes join their scope through the launcher. `prepare` runs in the worker
/// itself, before it takes any action.
impl ActionLimitsPort for Cgroup {
    type Scope = CgroupScope;

    async fn prepare(&self, reserve: Bytes) -> Result<Option<ActionMemoryPool>, PortError> {
        let pool = self.controller.prepare(reserve).await?;
        start_guard(&self.guard, &pool.cgroup, self.guard_timeout)
            .map_err(CgroupError::io(&self.guard))?;
        Ok(Some(pool))
    }

    async fn enter(
        &self,
        limits: &ActionLimits,
        pool: Option<&Path>,
        publish: impl FnOnce(&Path) -> io::Result<()> + Send,
    ) -> Result<CgroupScope, PortError> {
        let pool = pool.ok_or(CgroupError::MissingPool)?;
        Ok(self.controller.enter(limits, pool, publish)?)
    }

    async fn leave(&self, scope: CgroupScope) -> Result<ActionUsage, PortError> {
        Ok(self.controller.leave(&scope)?)
    }

    async fn reap_worker(&self, worker: u32, pool: &Path) -> Result<(), PortError> {
        Ok(self.controller.reap_worker(worker, pool).await?)
    }
}

fn start_guard(entrypoint: &Path, pool: &Path, timeout: Duration) -> io::Result<()> {
    let (ready, readiness) = mpsc::sync_channel(1);
    let entrypoint = entrypoint.to_path_buf();
    let pool = pool.to_path_buf();
    thread::Builder::new()
        .name("gang-guard-wait".to_owned())
        .spawn(move || match spawn_guard(&entrypoint, &pool, timeout) {
            Ok(mut child) => {
                let pid = child.id();
                if ready.send(Ok(())).is_err() {
                    let _ = child.kill();
                }
                match child.wait() {
                    Ok(status) => tracing::warn!(%status, pid, pool = %pool.display(), "worker-death guardian exited while worker is alive"),
                    Err(error) => tracing::warn!(%error, pid, pool = %pool.display(), "cannot reap worker-death guardian"),
                }
            }
            Err(error) => {
                let _ = ready.send(Err(error));
            }
        })?;
    readiness.recv().map_err(io::Error::other)?
}

fn spawn_guard(entrypoint: &Path, pool: &Path, timeout: Duration) -> io::Result<Child> {
    let deadline = Timespec::try_from(timeout).map_err(io::Error::other)?;
    let mut child = Command::new(entrypoint)
        .arg(std::process::id().to_string())
        .arg(pool)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()?;
    let result = (|| {
        let mut stdout = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("guardian pipe missing"))?;
        let mut fds = [PollFd::new(&stdout, PollFlags::IN)];
        if poll(&mut fds, Some(&deadline))? == 0 {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let mut ready = [0];
        stdout.read_exact(&mut ready)?;
        if ready != [GUARD_READY] {
            return Err(io::Error::other("invalid guardian readiness byte"));
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    result.map(|()| child)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use gang_spi::{ActionLimits, ActionLimitsPort, Plugin, PluginContext, PortError};
    use gang_types::AbsolutePathBuf;

    use super::Cgroup;
    use crate::config::CgroupConfig;

    /// The plugin context every test builds the cgroup plugin with.
    fn context() -> PluginContext<'static> {
        PluginContext {
            config_path: Path::new("gang.toml"),
        }
    }

    #[tokio::test]
    async fn the_plugin_surfaces_prepare_and_enter_failures_as_backend_errors() {
        let root = tempfile::tempdir().expect("create the cgroup root");
        let config = CgroupConfig {
            cgroup_root: AbsolutePathBuf::try_new(root.path().to_path_buf())
                .expect("the temporary directory is absolute"),
            ..Default::default()
        };
        let cgroup = Cgroup::build(config, &context()).expect("the plugin builds");

        let prepared = ActionLimitsPort::prepare(&cgroup, gang_types::Bytes::new(1_048_576)).await;
        assert!(matches!(prepared, Err(PortError::Backend(_))));

        let entered = ActionLimitsPort::enter(
            &cgroup,
            &ActionLimits {
                cpu_count: None,
                memory: None,
                cpu_weight: None,
            },
            None,
            |_| Ok(()),
        )
        .await;
        assert!(matches!(entered, Err(PortError::Backend(_))));
    }
}
