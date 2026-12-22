//! Waiting for a helper process to be collected by its parent.

use std::path::PathBuf;
use std::time::Duration;

use rustix::process::Pid;

use crate::TestResult;

/// How often `/proc` is asked whether the process is gone.
const POLL: Duration = Duration::from_millis(5);

/// The longest a retired helper may take to be collected: the worker's own `helper_reap_timeout`, past which
/// it drains with a typed error. Gang reports an attempt's completion before the mount supervisor has been
/// collected when it does not exit within `helper_reap_grace`, and keeps the attempt's slot until it is, so a
/// test that looks for the supervisor right after the completion can find it exited but still in `/proc`, its
/// descriptor table unreadable.
pub(crate) fn limit() -> Duration {
    crate::vfs_worker_config().vfs.helper_reap_timeout.get()
}

/// Waits until `/proc/<pid>` is gone, which is when the parent has collected the process, and fails naming
/// `role` and the process state when it is not gone within `limit`.
pub(crate) async fn wait_reaped(pid: Pid, role: &str, limit: Duration) -> TestResult {
    let proc = PathBuf::from(format!("/proc/{pid}"));
    let gone = async {
        loop {
            match std::fs::metadata(&proc) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
                Ok(_) => tokio::time::sleep(POLL).await,
            }
        }
    };
    match tokio::time::timeout(limit, gone).await {
        Ok(result) => Ok(result?),
        Err(_) => Err(format!(
            "{role} {pid} was not collected within {limit:?}: {}",
            state(&proc)
        )
        .into()),
    }
}

/// The scheduler state letter of `/proc/<pid>/stat`, `Z` being exited and not yet collected.
fn state(proc: &std::path::Path) -> String {
    std::fs::read_to_string(proc.join("stat"))
        .ok()
        .and_then(|stat| stat.rsplit_once(')')?.1.trim_start().chars().next())
        .map_or_else(
            || "state unreadable".to_owned(),
            |letter| format!("state {letter}"),
        )
}

#[cfg(test)]
mod tests {
    use std::process::{Child, Command};
    use std::time::Duration;

    use rustix::process::{self, WaitId, WaitIdOptions};

    use super::*;

    /// A child that has exited and not been collected: what the supervisor is between its exit and the
    /// worker's `wait`.
    fn exited_uncollected() -> Result<(Child, Pid), Box<dyn std::error::Error>> {
        let child = Command::new("true").spawn()?;
        let pid = Pid::from_raw(i32::try_from(child.id())?).ok_or("child pid")?;
        process::waitid(
            WaitId::Pid(pid),
            WaitIdOptions::EXITED | WaitIdOptions::NOWAIT,
        )?;
        Ok((child, pid))
    }

    #[tokio::test(start_paused = true)]
    async fn an_exited_process_is_waited_for_until_it_is_collected() -> TestResult {
        let (mut child, pid) = exited_uncollected()?;
        let wait = wait_reaped(pid, "helper", Duration::from_secs(30));
        tokio::pin!(wait);
        assert!(
            futures::poll!(&mut wait).is_pending(),
            "an exited, uncollected process was taken for reaped"
        );
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(futures::poll!(&mut wait).is_pending());
        child.wait()?;
        wait.await
    }

    #[tokio::test(start_paused = true)]
    async fn a_process_never_collected_fails_naming_its_state() -> TestResult {
        let (_child, pid) = exited_uncollected()?;
        let error = wait_reaped(pid, "helper", Duration::from_secs(30))
            .await
            .err()
            .ok_or("an uncollected process was taken for reaped")?
            .to_string();
        assert!(
            error.contains(&format!("helper {pid} was not collected within 30s"))
                && error.contains("state Z"),
            "{error}"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_collected_process_needs_no_wait() -> TestResult {
        let (mut child, pid) = exited_uncollected()?;
        child.wait()?;
        wait_reaped(pid, "helper", Duration::from_secs(30)).await
    }
}
