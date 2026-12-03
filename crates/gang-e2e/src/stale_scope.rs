//! Guard reaping and stale action scopes after `gang exec` is `SIGKILL`ed.
//! A guard normally reaps the scope, including a stray outside the process group; without the
//! guard, the live worker reaps it. A dead worker's scopes are gone before its replacement serves.

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::build_output::BuildOutcome;
use crate::check::Check;
use crate::errors::{E2eError, Result};
use crate::execution::{Execution, Lines, Proc, Role, held_build, scope_of};
use crate::names::stale_scope::{
    GONE_BEFORE_REPLACEMENT_SERVES, GONE_WITH_LIVE_GUARD, STRAY_STARTED, WORKER_REAPS_SCOPE,
};
use crate::oom::oom;
use crate::system::{Probe, System};

/// The marker carried by the stray process.
const STRAY_MARKER: &str = "e2e-stray";

/// What the journal and process table reveal about a stray.
#[derive(Debug)]
enum StrayObservation {
    /// The build ended without the stray reporting its pid.
    NeverReported,
    /// The stray reported its pid but was not in the deployment's process table.
    Gone { pid: u32 },
    /// The process was found without a cgroup scope.
    MissingScope { pid: u32 },
    /// The process and its scope were found.
    Started(Stray),
}

impl StrayObservation {
    /// Returns the stray or describes why it cannot be used for a scope check.
    fn into_started(
        self,
        stray: &str,
        build: &BuildOutcome,
        tail_lines: usize,
    ) -> std::result::Result<Stray, String> {
        match self {
            Self::NeverReported => Err(format!(
                "{stray} never reported its pid; the build exited with {:?}: {}",
                build.exit_code,
                build.stderr_tail(tail_lines)
            )),
            Self::Gone { pid } => Err(format!(
                "{stray} {pid} reported its pid but is not in the deployment's process table; \
                 the build exited with {:?}: {}",
                build.exit_code,
                build.stderr_tail(tail_lines)
            )),
            Self::MissingScope { pid } => Err(format!("{stray} {pid} has no cgroup scope")),
            Self::Started(stray) => Ok(stray),
        }
    }
}

#[derive(Debug)]
struct Stray {
    pid: u32,
    scope: PathBuf,
}

/// Runs under the noop sandbox with per-action cgroups and the worker's memory enforcement off.
/// It first runs the out-of-memory checks, then verifies guard reaping, live-worker reaping, and
/// that a dead worker's stale scope and stray are gone before its replacement serves.
///
/// # Errors
///
/// Returns the errors of the system's operations; a system that misbehaves is a failed [`Check`].
pub fn stale_scope<S: System, E: Execution>(
    system: &S,
    exec: &E,
    stderr_tail_lines: usize,
    hold_timeout: Duration,
) -> Result<Vec<Check>> {
    system.start_server()?;
    let mut checks = oom(system, exec, Probe::Pinned, stderr_tail_lines)?;

    let (held, observation, reaped) = guard_reaps(system, exec, hold_timeout)?;
    if let Err(failure) = observation.into_started("the stray", &held, stderr_tail_lines) {
        checks.push(Check::failed(STRAY_STARTED, failure.clone()));
        checks.extend(Check::skipped_all(
            [
                GONE_WITH_LIVE_GUARD,
                WORKER_REAPS_SCOPE,
                GONE_BEFORE_REPLACEMENT_SERVES,
            ],
            &format!("not reached: {failure}"),
        ));
        return Ok(checks);
    }
    checks.push(Check::passed(STRAY_STARTED));
    checks.push(Check::expect(GONE_WITH_LIVE_GUARD, reaped, || {
        "the guard, scope or stray remained after gang exec was killed".to_owned()
    }));
    checks.push(worker_reaps(system, exec, stderr_tail_lines, hold_timeout)?);
    replaced_worker(system, exec, &mut checks, stderr_tail_lines, hold_timeout)?;
    Ok(checks)
}

/// Observes cleanup with the guard alive when the wrapper is killed.
fn guard_reaps<S: System, E: Execution>(
    system: &S,
    exec: &E,
    hold_timeout: Duration,
) -> Result<(BuildOutcome, StrayObservation, bool)> {
    exec.set_go(false)?;
    let (held, observed) = held_build(system, exec, &[Probe::Stray], |lines| {
        let stray = match await_stray(exec, lines)? {
            StrayObservation::Started(stray) => stray,
            observation => return Ok((observation, false)),
        };
        let processes = exec.processes()?;
        let gang_exec = processes.iter().find(|p| p.role == Role::GangExec);
        let guard = gang_exec.and_then(|creator| {
            processes.iter().find(|p| {
                p.role
                    == (Role::GangGuard {
                        creator: creator.pid,
                    })
            })
        });
        if let Some(creator) = gang_exec {
            exec.kill(creator.pid)?;
        }
        let gone = match guard {
            Some(guard) => exec.await_gone(guard.pid, hold_timeout)?,
            None => false,
        };
        let reaped = gone
            && exec.await_cgroup_gone(&stray.scope, hold_timeout)?
            && exec.await_gone(stray.pid, hold_timeout)?;
        if !gone && let Some(guard) = guard {
            exec.kill(guard.pid)?;
        }
        cleanup(exec, &stray)?;
        Ok((StrayObservation::Started(stray), reaped))
    })?;
    Ok((held, observed.0, observed.1))
}

/// Observes cleanup of a guardless scope without submitting another build.
fn worker_reaps<S: System, E: Execution>(
    system: &S,
    exec: &E,
    stderr_tail_lines: usize,
    hold_timeout: Duration,
) -> Result<Check> {
    exec.set_go(false)?;
    let (held, (observation, failures)) = held_build(system, exec, &[Probe::Stray], |lines| {
        let stray = match await_stray(exec, lines)? {
            StrayObservation::Started(stray) => stray,
            observation => return Ok((observation, Vec::new())),
        };
        let worker = scope_worker(exec, &stray.scope)?;
        let mut failures = Vec::new();
        if kill_guard_and_exec(exec, &stray.scope, hold_timeout)? {
            if !exec.await_cgroup_gone(&stray.scope, hold_timeout)? {
                failures.push(format!("the scope {} still exists", stray.scope.display()));
            }
            if !exec.await_gone(stray.pid, hold_timeout)? {
                failures.push(format!("the stray {} still runs", stray.pid));
            }
            let worker_alive = match worker {
                Some(pid) => alive(exec, pid)?,
                None => false,
            };
            if !worker_alive {
                failures.push("the worker did not survive the wrapper's death".to_owned());
            }
        } else {
            failures.push("the gang exec or its guard was not observed to exit".to_owned());
        }
        cleanup(exec, &stray)?;
        Ok((StrayObservation::Started(stray), failures))
    })?;
    if let Err(failure) = observation.into_started("the second stray", &held, stderr_tail_lines) {
        return Ok(Check::failed(WORKER_REAPS_SCOPE, failure));
    }
    Ok(Check::expect(
        WORKER_REAPS_SCOPE,
        failures.is_empty(),
        || failures.join("; "),
    ))
}

fn replaced_worker<S: System, E: Execution>(
    system: &S,
    exec: &E,
    checks: &mut Vec<Check>,
    stderr_tail_lines: usize,
    hold_timeout: Duration,
) -> Result<()> {
    exec.set_go(false)?;
    let (held, stray) = held_build(system, exec, &[Probe::Stray], |lines| {
        let stray = match await_stray(exec, lines)? {
            StrayObservation::Started(stray) => stray,
            observation => return Ok((observation, Vec::new())),
        };
        // Freeze the worker's subtree first: the worker cannot signal the stray, and the frozen
        // worker keeps its instance lock, so Local Mode cannot retire its cgroup while the stray's
        // survival is observed. The worker is killed only after that observation.
        let mut unmet = Vec::new();
        let worker = scope_worker(exec, &stray.scope)?;
        let subtree = worker_subtree(&stray.scope);
        let frozen = match subtree {
            Some(subtree) => exec.freeze(subtree, true, hold_timeout)?,
            None => false,
        };
        if !frozen {
            unmet.push(format!(
                "the worker's cgroup above {} did not freeze",
                stray.scope.display()
            ));
        }
        if !kill_guard_and_exec(exec, &stray.scope, hold_timeout)? {
            unmet.push("the gang exec or its guard was not observed to exit".to_owned());
        }
        if !alive(exec, stray.pid)? {
            unmet.push(format!("the stray {} died with its gang exec", stray.pid));
        }
        if !exec.cgroup_exists(&stray.scope)? {
            unmet.push(format!(
                "the scope {} went with its gang exec",
                stray.scope.display()
            ));
        }
        if let Some(worker) = worker {
            exec.kill(worker)?;
            if !exec.await_gone(worker, hold_timeout)? {
                unmet.push(format!("the worker {worker} did not exit"));
            }
        } else {
            unmet.push("there was no worker to kill".to_owned());
        }
        if frozen && let Some(subtree) = subtree {
            exec.freeze(subtree, false, hold_timeout)?;
        }
        // Released only now, so the requeued attempt runs on the replacement worker.
        exec.set_go(true)?;
        Ok((StrayObservation::Started(stray), unmet))
    })?;
    let (observation, unmet) = stray;
    let stray = match observation.into_started("the third stray", &held, stderr_tail_lines) {
        Ok(stray) => stray,
        Err(failure) => {
            checks.push(Check::failed(GONE_BEFORE_REPLACEMENT_SERVES, failure));
            return Ok(());
        }
    };
    let next = system.build(&[Probe::Unconstrained])?;
    let mut failures = Vec::new();
    if !unmet.is_empty() {
        failures.push(format!(
            "the stray did not outlive its killed gang exec and worker: {}",
            unmet.join("; ")
        ));
    }
    if !next.succeeded() {
        failures.push(format!(
            "the build on the replacement worker ended with exit code {:?}",
            next.exit_code
        ));
    }
    if exec.cgroup_exists(&stray.scope)? {
        failures.push(format!(
            "the stale scope {} still exists",
            stray.scope.display()
        ));
    }
    if alive(exec, stray.pid)? {
        failures.push(format!("the stray {} still runs", stray.pid));
    }
    if failures.is_empty() {
        checks.push(Check::passed(GONE_BEFORE_REPLACEMENT_SERVES));
    } else {
        checks.push(Check::failed(
            GONE_BEFORE_REPLACEMENT_SERVES,
            failures.join("; "),
        ));
    }
    cleanup(exec, &stray)?;
    Ok(())
}

/// Reads a stray's pid from the journal and finds its process scope.
///
/// # Errors
///
/// Returns journal, process-table, and parse errors.
fn await_stray<E: Execution>(exec: &E, lines: &mut Lines<'_, E>) -> Result<StrayObservation> {
    let Some(line) = lines.await_prefix("stray ")? else {
        return Ok(StrayObservation::NeverReported);
    };
    let pid: u32 = line
        .trim_start_matches("stray ")
        .trim()
        .parse()
        .map_err(E2eError::parse("stray pid"))?;
    Ok(observe_stray(pid, exec.processes()?))
}

/// Finds the marked process and its scope in the process table.
fn observe_stray(pid: u32, processes: Vec<Proc>) -> StrayObservation {
    let Some(process) = processes.into_iter().find(|process| {
        process.pid == pid
            && matches!(&process.role, Role::Marked(marker) if marker == STRAY_MARKER)
    }) else {
        return StrayObservation::Gone { pid };
    };
    match process.cgroup {
        Some(scope) => StrayObservation::Started(Stray { pid, scope }),
        None => StrayObservation::MissingScope { pid },
    }
}

/// Kills the scope creator's guard, waits for it to exit, then kills the creator.
fn kill_guard_and_exec<E: Execution>(exec: &E, scope: &Path, timeout: Duration) -> Result<bool> {
    let processes = exec.processes()?;
    for creator in processes.iter().filter(|p| p.role == Role::GangExec) {
        if scope_of(exec, creator)?.as_deref() != Some(scope) {
            continue;
        }
        let Some(guard) = processes.iter().find(|p| {
            p.role
                == (Role::GangGuard {
                    creator: creator.pid,
                })
        }) else {
            return Ok(false);
        };
        exec.kill(guard.pid)?;
        if !exec.await_gone(guard.pid, timeout)? {
            return Ok(false);
        }
        exec.kill(creator.pid)?;
        return exec.await_gone(creator.pid, timeout);
    }
    Ok(false)
}

fn scope_worker<E: Execution>(exec: &E, scope: &Path) -> Result<Option<u32>> {
    let Some(subtree) = worker_subtree(scope) else {
        return Ok(None);
    };
    Ok(exec.processes()?.into_iter().find_map(|process| {
        (process.role == Role::Worker
            && process.cgroup.as_deref().and_then(Path::parent) == Some(subtree))
        .then_some(process.pid)
    }))
}

/// Returns whether `pid` is a live deployment process.
///
/// # Errors
///
/// Returns process-table errors.
fn alive<E: Execution>(exec: &E, pid: u32) -> Result<bool> {
    Ok(exec.processes()?.iter().any(|process| process.pid == pid))
}

/// The worker's delegated subtree that holds the action scope `scope`: `<subtree>/actions/<scope>`.
fn worker_subtree(scope: &Path) -> Option<&Path> {
    scope.parent()?.parent()
}

/// Kills the stray if it is still alive.
///
/// # Errors
///
/// Returns process-table and signal errors.
fn cleanup<E: Execution>(exec: &E, stray: &Stray) -> Result<()> {
    if alive(exec, stray.pid)? {
        exec.kill(stray.pid)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{STRAY_MARKER, StrayObservation, observe_stray};
    use crate::build_output::BuildOutcome;
    use crate::execution::{Proc, Role};

    #[test]
    fn missing_scope_names_the_observed_process() {
        let observation = observe_stray(
            42,
            vec![Proc {
                pid: 42,
                role: Role::Marked(STRAY_MARKER.to_owned()),
                cgroup: None,
                instance: None,
            }],
        );
        assert!(matches!(
            &observation,
            StrayObservation::MissingScope { pid: 42 }
        ));
        assert_eq!(
            observation
                .into_started("the stray", &BuildOutcome::new(Some(0), String::new()), 2)
                .err()
                .as_deref(),
            Some("the stray 42 has no cgroup scope")
        );
    }

    #[test]
    fn an_unlisted_stray_is_gone_not_unreported() {
        let observation = observe_stray(42, vec![]);
        assert!(matches!(&observation, StrayObservation::Gone { pid: 42 }));
        assert_eq!(
            observation
                .into_started(
                    "the stray",
                    &BuildOutcome::new(Some(1), "a\nb\nc".to_owned()),
                    2,
                )
                .err()
                .as_deref(),
            Some(
                "the stray 42 reported its pid but is not in the deployment's process table; \
                 the build exited with Some(1): b\nc"
            )
        );
    }

    #[test]
    fn an_unreported_stray_quotes_the_build() {
        assert_eq!(
            StrayObservation::NeverReported
                .into_started(
                    "the stray",
                    &BuildOutcome::new(Some(1), "a\nb\nc".to_owned()),
                    2,
                )
                .err()
                .as_deref(),
            Some("the stray never reported its pid; the build exited with Some(1): b\nc")
        );
    }
}
