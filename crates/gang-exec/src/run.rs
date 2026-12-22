//! The `gang exec` entry point: from the process invocation to the action's exit status.

use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use gang_config::{PluginSet, SandboxFile};
use gang_spi::{
    ActionCommand, ActionExecutionSpec, ActionIsolationPort, ActionLimitsPort, ActionReport,
    ActionUsage, EagerAttempt, MountedWork, NetworkAccess, ReadOnlyTree, ReportedAction,
    SIDE_CHANNEL_FILE_ENV, Workspace,
};
use gang_spi::{PluginContext, PortError};
use gang_types::{Capability, CapabilityRequest};

use crate::action_directory::ActionDirectory;
use crate::errors::ExecError;
use crate::execute::{Action, ExecutionHooks, execute, exit_status};
use crate::properties::ActionProperties;
use crate::side_channel;
use crate::terminations;

/// The process `gang exec` was started with: what it runs and where.
#[derive(Debug, Clone, Copy)]
pub struct Invocation<'a> {
    /// The absolute path of the `gang-exec` link the process was started through.
    pub entrypoint: &'a Path,
    /// The command and its arguments; the first is the program.
    pub argv: &'a [OsString],
    /// The environment the process was started with; the side-channel path is withheld.
    pub environment: &'a [(OsString, OsString)],
    /// The working directory the process was started in.
    pub working_directory: &'a Path,
}

/// Runs the action `argv` as `gang exec` does and returns its exit status.
///
/// Takes the entrypoint, the arguments, the environment and the working directory from the
/// process, and runs them with [`run_with`]. Managed actions return their outcome via the report.
///
/// The worker signals action process groups, owns the published cgroup, and may kill `gang exec`
/// itself by PID.
///
/// # Errors
///
/// [`ExecError`] for any failure before or while running the action.
pub fn run<P, S, L>(
    entrypoint: &Path,
    argv: &[OsString],
    build_sandbox: impl FnOnce(P::SandboxKey, P::Sandbox, &PluginContext<'_>) -> Result<S, PortError>,
    build_limits: impl FnOnce(P::Limits, &PluginContext<'_>) -> Result<L, PortError>,
) -> Result<ExitCode, ExecError>
where
    P: PluginSet,
    S: ActionIsolationPort,
    L: ActionLimitsPort,
{
    run_process::<P, S, L>(entrypoint, argv, build_sandbox, build_limits, Mode::Eager)
}

/// Runs an action after its VFS mounts have been entered.
///
/// # Errors
///
/// Returns [`ExecError`] if preparing or running the action fails.
pub fn run_in_mounted_work<P, S, L>(
    entrypoint: &Path,
    argv: &[OsString],
    build_sandbox: impl FnOnce(P::SandboxKey, P::Sandbox, &PluginContext<'_>) -> Result<S, PortError>,
    build_limits: impl FnOnce(P::Limits, &PluginContext<'_>) -> Result<L, PortError>,
) -> Result<ExitCode, ExecError>
where
    P: PluginSet,
    S: ActionIsolationPort,
    L: ActionLimitsPort,
{
    run_process::<P, S, L>(entrypoint, argv, build_sandbox, build_limits, Mode::Mounted)
}

#[derive(Clone, Copy)]
enum Mode {
    Eager,
    Mounted,
}

fn run_process<P, S, L>(
    entrypoint: &Path,
    argv: &[OsString],
    build_sandbox: impl FnOnce(P::SandboxKey, P::Sandbox, &PluginContext<'_>) -> Result<S, PortError>,
    build_limits: impl FnOnce(P::Limits, &PluginContext<'_>) -> Result<L, PortError>,
    mode: Mode,
) -> Result<ExitCode, ExecError>
where
    P: PluginSet,
    S: ActionIsolationPort,
    L: ActionLimitsPort,
{
    let environment: Vec<(OsString, OsString)> = std::env::vars_os().collect();
    let working_directory = std::env::current_dir().map_err(ExecError::WorkingDirectory)?;
    run_inner::<P, S, L>(
        &Invocation {
            entrypoint,
            argv,
            environment: &environment,
            working_directory: &working_directory,
        },
        build_sandbox,
        build_limits,
        mode,
        gang_os::join_parent_group,
        |action_dir| gang_os::DescendantTracker::start(action_dir, None).map(Some),
    )
}

/// Runs the action in `invocation` as `gang exec` does and returns its exit status.
///
/// Steps, in order: reject an empty command; reject a relative entrypoint; read the sandbox file
/// beside the entrypoint; read the action properties from the environment; resolve the action
/// directory and the working directory inside it under the work directory the file records,
/// rejecting a working directory outside it; the sandbox gets both, so it can expose the whole
/// action directory; build the sandbox and, when the file has limits, the limits plugin; then run
/// the action on a dedicated current-thread runtime. The single runtime thread keeps per-action
/// startup minimal.
///
/// Termination signals are handled for the whole run on that runtime. `leave_action_group` is
/// chosen by the caller and runs once an action that shares the process group of `gang exec`
/// exists; the `gang exec` entrypoint uses it to move into the worker's process group, outside the
/// action's signalled process groups. An action in its own process group leaves `gang exec` in the
/// original group, where it receives each termination and relays it.
///
/// The side-channel path is withheld from the sandbox and validated against the protected
/// per-action directory beneath the canonical work root before creating a new report.
///
/// # Errors
///
/// [`ExecError`] for any failure before or while running the action. A sandbox outcome is
/// published through the worker report when configured; direct invocations return its exit code.
pub fn run_with<P, S, L>(
    invocation: &Invocation<'_>,
    build_sandbox: impl FnOnce(P::SandboxKey, P::Sandbox, &PluginContext<'_>) -> Result<S, PortError>,
    build_limits: impl FnOnce(P::Limits, &PluginContext<'_>) -> Result<L, PortError>,
    leave_action_group: impl FnOnce() -> io::Result<()>,
) -> Result<ExitCode, ExecError>
where
    P: PluginSet,
    S: ActionIsolationPort,
    L: ActionLimitsPort,
{
    run_inner::<P, S, L>(
        invocation,
        build_sandbox,
        build_limits,
        Mode::Eager,
        leave_action_group,
        |_| Ok(None),
    )
}

fn resolve_network<'a>(
    request: CapabilityRequest,
    grants: &std::collections::BTreeSet<Capability>,
    egress: Option<&'a gang_types::PublicEgressPolicy>,
    controller_endpoints: &'a [gang_types::Url],
) -> Result<NetworkAccess<'a>, ExecError> {
    match request {
        CapabilityRequest::NotRequested => Ok(NetworkAccess::Offline),
        CapabilityRequest::Requested => {
            if !grants.contains(&Capability::Network) {
                return Err(ExecError::NetworkNotGranted);
            }
            let policy = egress.ok_or(ExecError::NetworkPolicyMissing)?;
            if controller_endpoints.is_empty() {
                return Err(ExecError::NetworkEndpointsMissing);
            }
            Ok(NetworkAccess::PublicEgress {
                policy,
                controller_endpoints,
            })
        }
    }
}

/// Runs an invocation using the limits and tracker supplied by the caller.
fn run_inner<P, S, L>(
    invocation: &Invocation<'_>,
    build_sandbox: impl FnOnce(P::SandboxKey, P::Sandbox, &PluginContext<'_>) -> Result<S, PortError>,
    build_limits: impl FnOnce(P::Limits, &PluginContext<'_>) -> Result<L, PortError>,
    mode: Mode,
    leave_action_group: impl FnOnce() -> io::Result<()>,
    start_tracker: impl FnOnce(&Path) -> io::Result<Option<gang_os::DescendantTracker>>,
) -> Result<ExitCode, ExecError>
where
    P: PluginSet,
    S: ActionIsolationPort,
    L: ActionLimitsPort,
{
    let command = ActionCommand::from_argv(invocation.argv).ok_or(ExecError::NoCommand)?;
    if !invocation.entrypoint.is_absolute() {
        return Err(ExecError::EntrypointNotAbsolute {
            entrypoint: invocation.entrypoint.to_path_buf(),
        });
    }
    let path = SandboxFile::<P>::beside(invocation.entrypoint);
    let file = read_sandbox_file::<P>(&path)?;
    let properties = ActionProperties::from_environment(invocation.environment)?;
    let network = resolve_network(
        properties.network,
        &file.actions.grants,
        file.execution.egress.as_ref(),
        &file.controller_endpoints,
    )?;
    let directory = ActionDirectory::try_new(&file.work_directory, invocation.working_directory)?;
    let side_channel_inputs = side_channel::read_inputs(invocation.environment, &directory.path)?;
    let context = PluginContext {
        config_path: Path::new(&path),
    };

    let sandbox =
        build_sandbox(file.selected, file.sandbox, &context).map_err(ExecError::Sandbox)?;
    let limits = file
        .limits
        .map(|config| build_limits(config, &context))
        .transpose()
        .map_err(|source| {
            let error = ExecError::Limits(source);
            report_failure(invocation.environment, &directory.path, &error, None);
            error
        })?;
    let mut tracker = start_tracker(&directory.path).map_err(ExecError::CleanupActionGroup)?;

    let environment: Vec<_> = invocation
        .environment
        .iter()
        .filter(|(name, _)| name != SIDE_CHANNEL_FILE_ENV)
        .cloned()
        .collect();

    let read_only_trees: Vec<ReadOnlyTree<'_>> = side_channel_inputs
        .read_only_trees
        .iter()
        .map(|tree| ReadOnlyTree {
            source: &tree.source,
            target: &tree.target,
            work_directory: &tree.work_directory,
        })
        .collect();
    let ephemeral_dirs: Vec<&Path> = side_channel_inputs
        .ephemeral_dirs
        .iter()
        .map(PathBuf::as_path)
        .collect();
    let work = directory.path.join("work");
    let tmp = directory.path.join("tmp");
    let workspace = match mode {
        Mode::Eager => Workspace::Eager(EagerAttempt {
            root: &directory.path,
        }),
        Mode::Mounted => Workspace::Mounted(MountedWork {
            root: &work,
            tmp: &tmp,
        }),
    };
    // Mounted work supplies its own inputs and scratch; eager-only mounts must not be applied.
    let (read_only_trees, ephemeral_dirs) = match mode {
        Mode::Eager => (read_only_trees.as_slice(), ephemeral_dirs.as_slice()),
        Mode::Mounted => (&[][..], &[][..]),
    };
    let mut action_limits = properties.limits;
    action_limits.cpu_weight = side_channel_inputs.cpu_weight;

    let action = Action {
        spec: ActionExecutionSpec {
            command,
            read_only_trees,
            ephemeral_dirs,
            environment: &environment,
            workspace,
            working_directory: &directory.working_directory,
            network,
            memory_cgroup: None,
            launcher: &[],
        },
        limits: action_limits,
        cgroup_pool: side_channel_inputs.cgroup_pool.as_deref(),
    };
    run_action(
        &sandbox,
        limits.as_ref(),
        &action,
        Accounting {
            action_dir: &directory.path,
            environment: invocation.environment,
        },
        leave_action_group,
        tracker.as_mut(),
    )
}

#[derive(Clone, Copy)]
struct Accounting<'a> {
    action_dir: &'a Path,
    environment: &'a [(OsString, OsString)],
}

fn run_action<S: ActionIsolationPort, L: ActionLimitsPort>(
    sandbox: &S,
    limits: Option<&L>,
    action: &Action<'_>,
    accounting: Accounting<'_>,
    leave_action_group: impl FnOnce() -> io::Result<()>,
    tracker: Option<&mut gang_os::DescendantTracker>,
) -> Result<ExitCode, ExecError> {
    let Accounting {
        action_dir,
        environment,
    } = accounting;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(gang_spi::EXEC_RUNTIME_TASKS - 1)
        .enable_all()
        .build()
        .map_err(ExecError::Runtime)?;
    let execution = runtime.block_on(async {
        let mut terminations = terminations::listen().map_err(ExecError::Signals)?;
        execute(
            sandbox,
            limits,
            action,
            &mut terminations,
            ExecutionHooks {
                publish_cgroup: |cgroup: &Path| {
                    side_channel::publish_cgroup(environment, action_dir, cgroup)
                },
                publish_pid: |pid| {
                    side_channel::publish_pid(environment, action_dir, pid);
                },
                leave_action_group,
                cleanup_action_group: || {
                    if let Some(tracker) = tracker {
                        let raw = i32::try_from(std::process::id())
                            .map_err(|_| io::Error::other("invalid action process group"))?;
                        let group = rustix::process::Pid::from_raw(raw)
                            .ok_or_else(|| io::Error::other("invalid action process group"))?;
                        tracker.drain(group, std::time::Duration::from_secs(10))?;
                    }
                    Ok(())
                },
            },
        )
        .await
    });
    // Cancelled DNS lookups may still occupy the blocking pool; do not wait for them on exit.
    runtime.shutdown_background();
    match execution {
        Ok(execution) => {
            let code = exit_status(execution.outcome);
            if let Some(path) = side_channel::channel_path(environment) {
                let report =
                    ActionReport::new(ReportedAction::ActionExited { code }, execution.usage);
                side_channel::report(action_dir, path, &report);
                Ok(ExitCode::SUCCESS)
            } else {
                Ok(ExitCode::from(code))
            }
        }
        Err(failure) => {
            report_failure(environment, action_dir, &failure.error, failure.usage);
            Err(failure.error)
        }
    }
}

fn report_failure(
    environment: &[(OsString, OsString)],
    action_dir: &Path,
    error: &ExecError,
    usage: Option<ActionUsage>,
) {
    let Some(path) = side_channel::channel_path(environment) else {
        return;
    };
    let cause = gang_types::error_chain(error).to_string();
    let outcome = match error {
        ExecError::Limits(_) => ReportedAction::LimitsSetupFailed { cause },
        ExecError::LimitsUsage(_) => ReportedAction::UsageReadFailed { cause },
        _ => ReportedAction::WrapperFailed { cause },
    };
    side_channel::report(action_dir, path, &ActionReport::new(outcome, usage));
}

/// Reads and parses the sandbox file at `path`.
///
/// # Errors
///
/// Returns [`ExecError`] if the file cannot be read or parsed.
pub fn read_sandbox_file<P: PluginSet>(path: &Path) -> Result<SandboxFile<P>, ExecError> {
    let text = fs::read_to_string(path).map_err(|source| ExecError::ReadSandboxFile {
        path: path.to_path_buf(),
        source,
    })?;
    text.parse::<SandboxFile<P>>()
        .map_err(|error| ExecError::SandboxFile {
            path: path.to_path_buf(),
            reason: error.to_string(),
        })
}
