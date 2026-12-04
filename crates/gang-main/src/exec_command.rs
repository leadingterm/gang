//! The `gang exec` handler: runs one action in its configured sandbox.
//!
//! The action owns stdout and stderr. The handler reports wrapper errors to stderr and uses a
//! distinct exit status for retryable limits failures on the worker link. The executor owns the
//! action runtime.

use std::ffi::OsString;
use std::path::Path;
use std::process::ExitCode;

use gang_exec::ExecError;
use gang_spi::{EXEC_LINK_NAME, LIMITS_FAILURE_EXIT_CODE};

use crate::errors::{MainError, Result};
use crate::output::Output;
use crate::plugins::{Limits, Plugins, Sandbox};

/// Runs `argv` in the sandbox described beside `entrypoint` and returns the action's exit status.
pub(crate) fn run(entrypoint: &Path, argv: &[OsString]) -> Result<ExitCode> {
    Ok(gang_exec::run::<Plugins, _, _>(
        entrypoint,
        argv,
        |key, plugin, context| Sandbox::build(key, plugin, context).map_err(|error| error.source),
        |config, context| Limits::build(config, context).map_err(|error| error.source),
    )?)
}

/// Runs the worker link and preserves the distinction between action exits and limits failures.
pub(crate) fn run_link(entrypoint: &Path, argv: &[OsString]) -> ExitCode {
    match run(entrypoint, argv) {
        Ok(code) => code,
        Err(error) => {
            let fallback = Output::from_environment().failure(EXEC_LINK_NAME, &error);
            if matches!(
                error,
                MainError::Exec(ExecError::Limits(_) | ExecError::LimitsUsage(_))
            ) {
                ExitCode::from(LIMITS_FAILURE_EXIT_CODE)
            } else {
                fallback
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::Path;

    use gang_exec::ExecError;

    use super::run;
    use crate::errors::MainError;

    #[test]
    fn empty_argv_is_rejected_before_any_file_is_read() {
        let result = run(Path::new("/nonexistent/gang-exec"), &[]);
        assert!(matches!(result, Err(MainError::Exec(ExecError::NoCommand))));
    }

    #[test]
    fn relative_entrypoint_is_rejected_before_any_file_is_read() {
        let argv = [OsString::from("true")];
        let result = run(Path::new("gang-exec"), &argv);
        assert!(matches!(
            result,
            Err(MainError::Exec(ExecError::EntrypointNotAbsolute { .. }))
        ));
    }
}

#[cfg(all(test, target_os = "linux"))]
mod worker_link_tests {
    use std::fs;
    use std::process::ExitCode;
    use std::time::Duration;

    use gang_spi::{EXEC_LINK_NAME, LIMITS_FAILURE_EXIT_CODE};
    use gang_testkit::{ChildTest, TestResult};

    const MISSING_POOL: ChildTest =
        ChildTest::new("exec_command::worker_link_tests::missing_pool_child");

    #[tokio::test]
    async fn action_without_a_worker_pool_exits_with_retryable_status() -> TestResult {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let working = root.join("attempt/work");
        fs::create_dir_all(&working)?;
        let link = root.join(EXEC_LINK_NAME);
        fs::write(
            root.join("sandbox.toml"),
            format!(
                "work_directory = {root:?}\nselected = \"noop\"\n\n[sandbox.noop]\nenvironment = \"host:test\"\n\n[limits.cgroup]\n"
            ),
        )?;
        let mut command = tokio::process::Command::from(MISSING_POOL.command()?);
        command
            .env_clear()
            .env("TEST_EXEC_LINK", link)
            .current_dir(working)
            .kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(15), command.output()).await??;
        MISSING_POOL.assert_completed(&output);
        Ok(())
    }

    #[test]
    #[ignore = "child test helper for a worker link without a pool"]
    fn missing_pool_child() -> TestResult {
        let link = std::env::var_os("TEST_EXEC_LINK").ok_or("missing exec link")?;
        let status = crate::dispatch::run(&[link, "nonexistent-action".into()]);
        assert_eq!(status, ExitCode::from(LIMITS_FAILURE_EXIT_CODE));
        MISSING_POOL.complete();
        Ok(())
    }
}
