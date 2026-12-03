//! Runs one action in its sandbox, inside its limits scope, and maps the outcome to an exit status.

use std::io;
use std::path::Path;

use futures::{Stream, StreamExt};
use gang_config::InputLinks;
use gang_spi::{
    ActionExecutionOutcome, ActionExecutionSpec, ActionIsolationPort, ActionLimits,
    ActionLimitsPort, ActionScope, ActionUsage, SandboxedAction, Termination, Workspace,
};

use crate::{ExecError, break_hard_links};

/// One action as `gang exec` receives it: what to run and the limits it was granted.
#[derive(Debug, Clone, Copy)]
pub struct Action<'a> {
    /// The command, environment, working directory and network request of the action.
    pub spec: ActionExecutionSpec<'a>,
    /// The resources the action reserves; enforced only when a limits port is given.
    pub limits: ActionLimits,
    /// The worker's pool, when the kernel limits are backed by a cgroup.
    pub cgroup_pool: Option<&'a Path>,
}

/// The action's outcome and the limits scope's usage, when limits were configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Execution {
    /// The real outcome of the action.
    pub outcome: ActionExecutionOutcome,
    /// Usage measured before leaving the scope.
    pub usage: Option<ActionUsage>,
}
/// An execution error and any usage measured when leaving its limits scope.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct ExecFailure {
    /// The original execution failure.
    #[source]
    pub error: ExecError,
    /// Usage measured before leaving the scope, if available.
    pub usage: Option<ActionUsage>,
}

impl From<ExecError> for ExecFailure {
    fn from(error: ExecError) -> Self {
        Self { error, usage: None }
    }
}

/// Lifecycle callbacks invoked by [`execute`] at the trusted boundary around sandbox execution.
pub struct ExecutionHooks<C, P, L, D> {
    /// Publishes the planned cgroup path before it is created.
    pub publish_cgroup: C,
    /// Publishes the sandbox's trusted host accounting PID once started.
    pub publish_pid: P,
    /// Moves `gang exec` out of the action's process group when the action shares it.
    pub leave_action_group: L,
    /// Terminates and drains any surviving descendants in a shared action process group on exit.
    pub cleanup_action_group: D,
}

impl<C, P, L, D> std::fmt::Debug for ExecutionHooks<C, P, L, D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExecutionHooks")
            .finish_non_exhaustive()
    }
}

/// Runs `action` in `sandbox`.
///
/// The steps, in order, are: break the hard links under the action directory when `input_links` is
/// `break`; enter a limits scope when `limits` is given, which creates and limits the scope while
/// `gang exec` stays outside it; start the action through the scope's launcher, so it runs inside the scope
/// from its first instruction; call `leave_action_group` once an action that shares the process
/// group of `gang exec` exists (the caller moves `gang exec` out of that group; an action in its
/// own group, which the sandbox relays to, leaves `gang exec` where it is); wait for the action,
/// while each termination is relayed to the action (`SandboxedAction::relay`); clean up any
/// surviving descendants in a shared action process group; leave the scope.
/// `publish_cgroup` hands reclamation to the worker before the scope exists.
/// A termination received before startup completes cancels startup and prevents the action from running.
///
/// `gang exec` never enters the scope, so an out-of-memory kill of the scope never reaches it.
/// The scope is left whenever it was entered, even when the sandbox failed. A sandbox or limits
/// error from the run takes precedence over a failure to leave the scope.
///
/// # Errors
///
/// - [`ExecError::LinkBreak`] when a hard link cannot be broken; the sandbox does not start.
/// - [`ExecError::Limits`] when the scope cannot be entered; the sandbox does not start. It is
///   also returned when the action succeeded but the scope cannot be left.
/// - [`ExecError::Sandbox`] when the sandbox cannot start the action or the action fails.
/// - [`ExecError::LeaveActionGroup`] when `leave_action_group` fails; the action is dropped.
/// - [`ExecError::CleanupActionGroup`] when draining a shared action process group fails.
/// - [`ExecError::Signals`] when a termination signal cannot be read.
pub async fn execute<S, L, C, P, G, D>(
    sandbox: &S,
    limits: Option<&L>,
    input_links: InputLinks,
    action: &Action<'_>,
    terminations: &mut (impl Stream<Item = io::Result<Termination>> + Unpin),
    hooks: ExecutionHooks<C, P, G, D>,
) -> Result<Execution, ExecFailure>
where
    S: ActionIsolationPort,
    L: ActionLimitsPort,
    C: FnOnce(&Path) -> io::Result<()> + Send,
    P: FnOnce(Option<u32>),
    G: FnOnce() -> io::Result<()>,
    D: FnOnce() -> io::Result<()>,
{
    if let (InputLinks::Break, Workspace::Eager(attempt)) = (input_links, action.spec.workspace) {
        break_hard_links(attempt.root).map_err(ExecError::from)?;
    }
    let ExecutionHooks {
        publish_cgroup,
        publish_pid,
        leave_action_group,
        cleanup_action_group,
    } = hooks;
    let Some(port) = limits else {
        let outcome = start_and_wait(
            sandbox,
            &action.spec,
            terminations,
            publish_pid,
            leave_action_group,
            cleanup_action_group,
        )
        .await?;
        return Ok(Execution {
            outcome,
            usage: None,
        });
    };
    let scope = port
        .enter(&action.limits, action.cgroup_pool, publish_cgroup)
        .await
        .map_err(ExecError::Limits)?;
    let memory_cgroup = scope.memory_cgroup();
    let spec = ActionExecutionSpec {
        launcher: scope.launcher(),
        memory_cgroup: memory_cgroup.as_deref(),
        ..action.spec
    };
    let outcome = start_and_wait(
        sandbox,
        &spec,
        terminations,
        publish_pid,
        leave_action_group,
        cleanup_action_group,
    )
    .await;
    let usage = port.leave(scope).await;
    match (outcome, usage) {
        (Ok(outcome), Ok(usage)) => {
            log_usage(&usage);
            Ok(Execution {
                outcome,
                usage: Some(usage),
            })
        }
        (Ok(_), Err(error)) => Err(ExecError::Limits(error).into()),
        (Err(error), Ok(usage)) => {
            log_usage(&usage);
            Err(ExecFailure {
                error,
                usage: Some(usage),
            })
        }
        (Err(error), Err(leave)) => {
            tracing::warn!(error = %gang_types::error_chain(&leave), "cannot leave the action's limits scope");
            Err(error.into())
        }
    }
}

/// Cancels a pending startup on termination, before handing a started action to the relay loop.
async fn start_and_wait<S: ActionIsolationPort>(
    sandbox: &S,
    spec: &ActionExecutionSpec<'_>,
    terminations: &mut (impl Stream<Item = io::Result<Termination>> + Unpin),
    publish_pid: impl FnOnce(Option<u32>),
    leave_action_group: impl FnOnce() -> io::Result<()>,
    cleanup_group: impl FnOnce() -> io::Result<()>,
) -> Result<ActionExecutionOutcome, ExecError> {
    let mut running = tokio::select! {
        biased;
        Some(request) = terminations.next() => {
            return Ok(ActionExecutionOutcome::Signaled(
                request.map_err(ExecError::Signals)?.signal(),
            ));
        }
        started = sandbox.start(spec) => started.map_err(ExecError::Sandbox)?,
    };
    publish_pid(running.accounting_pid());
    let shared = running.shares_host_group();
    leave_if_shared(&running, leave_action_group)?;
    let outcome = wait_relaying(&mut running, terminations).await;
    if shared {
        cleanup_group().map_err(ExecError::CleanupActionGroup)?;
    }
    outcome
}

/// Waits for `running` to end, passing each termination that `terminations` receives on to the
/// action. The wait is kept across relays, so it resumes where it left off.
async fn wait_relaying(
    running: &mut SandboxedAction,
    terminations: &mut (impl Stream<Item = io::Result<Termination>> + Unpin),
) -> Result<ActionExecutionOutcome, ExecError> {
    loop {
        tokio::select! {
            outcome = running.wait() => return outcome.map_err(ExecError::Sandbox),
            Some(request) = terminations.next() => {
                running
                    .relay(request.map_err(ExecError::Signals)?)
                    .map_err(ExecError::Sandbox)?;
            }
        }
    }
}

/// Moves `gang exec` out of the action's process group when the action shares it, so the group
/// kill at the end of the kill grace spares `gang exec`. An action in its own process group keeps
/// `gang exec` in the original group, which the worker signals, so every termination reaches
/// `gang exec` and is relayed, including one that arrives before the sandbox has started the
/// action.
fn leave_if_shared(
    running: &SandboxedAction,
    leave_action_group: impl FnOnce() -> io::Result<()>,
) -> Result<(), ExecError> {
    if running.shares_host_group() {
        leave_action_group().map_err(ExecError::LeaveActionGroup)
    } else {
        Ok(())
    }
}

/// Maps an action's outcome to the exit status `gang exec` reports.
///
/// An exit code is kept as is. A signal `n` is reported as `128 + n`, the shell convention. Only
/// the low 8 bits survive the operating system's exit status, so the result is those bits, which
/// is what the process exit truncates to anyway.
#[must_use]
pub fn exit_status(outcome: ActionExecutionOutcome) -> u8 {
    match outcome {
        ActionExecutionOutcome::Exited(code) => code.to_le_bytes()[0],
        ActionExecutionOutcome::Signaled(signal) => signal.saturating_add(128).to_le_bytes()[0],
    }
}

/// Records what the limits scope measured for the action.
fn log_usage(usage: &ActionUsage) {
    tracing::info!(
        peak_memory = ?usage.peak_memory,
        cpu_time = ?usage.cpu_time,
        oom_kills = usage.oom_kills,
        "action finished"
    );
}
