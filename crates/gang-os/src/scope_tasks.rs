//! Bounded Linux task diagnostics for a cgroup that did not drain.

use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::num::NonZeroU32;
use std::path::Path;

const MAX_SCOPES: usize = 32;
const MAX_TASKS: usize = 16;
const STATUS_PREFIX_BYTES: u64 = 1024;

/// A sampled thread in an action scope.
#[derive(Debug, PartialEq, Eq)]
pub struct ScopeTask {
    /// Thread group ID (the process PID).
    pub pid: NonZeroU32,
    /// Kernel thread ID.
    pub tid: NonZeroU32,
    /// Kernel task name, not a command line or arguments.
    pub comm: String,
    /// Kernel task state, such as `D` for uninterruptible sleep.
    pub state: char,
    /// Kernel wait channel, if the worker could read a nonzero value.
    pub wchan: Option<String>,
}

/// Diagnostic sample of a cgroup and its descendants. Nothing here determines attempt success.
#[derive(Debug, Default)]
pub struct ScopeTasks {
    /// Task records available when sampled.
    pub tasks: Vec<ScopeTask>,
    /// A read failed, a task disappeared, or a sampling limit was reached.
    pub partial: bool,
}

/// Samples up to 16 threads from up to 32 cgroups, tolerating concurrent task exit.
#[must_use]
pub fn scope_tasks(scope: &Path) -> ScopeTasks {
    ScopeTasks::read(scope, Path::new("/proc"))
}

impl ScopeTasks {
    fn read(scope: &Path, proc_root: &Path) -> Self {
        let mut snapshot = Self::default();
        let mut groups = vec![scope.to_path_buf()];
        let mut discovered = 1;
        let mut examined = 0;
        'groups: while let Some(group) = groups.pop() {
            if let Ok(file) = File::open(group.join("cgroup.threads")) {
                for line in BufReader::new(file).lines() {
                    if examined == MAX_TASKS {
                        snapshot.partial = true;
                        break 'groups;
                    }
                    examined += 1;
                    let tid = line.ok().and_then(|line| line.parse().ok());
                    if let Some(tid) = tid
                        && snapshot.tasks.iter().any(|task| task.tid == tid)
                    {
                        continue;
                    }
                    if let Some(task) = tid.and_then(|tid| read_task(proc_root, tid)) {
                        snapshot.tasks.push(task);
                    } else {
                        snapshot.partial = true;
                    }
                }
            } else {
                snapshot.partial = true;
            }

            let Ok(entries) = fs::read_dir(group) else {
                snapshot.partial = true;
                continue;
            };
            for entry in entries {
                let Ok(entry) = entry else {
                    snapshot.partial = true;
                    continue;
                };
                match entry.file_type() {
                    Ok(kind) if kind.is_dir() => {
                        if discovered == MAX_SCOPES {
                            snapshot.partial = true;
                            break;
                        }
                        discovered += 1;
                        groups.push(entry.path());
                    }
                    Ok(_) => {}
                    Err(_) => snapshot.partial = true,
                }
            }
        }
        snapshot
    }
}

fn read_task(proc_root: &Path, tid: NonZeroU32) -> Option<ScopeTask> {
    let task = proc_root.join(tid.to_string());
    let mut status = Vec::new();
    File::open(task.join("status"))
        .ok()?
        .take(STATUS_PREFIX_BYTES)
        .read_to_end(&mut status)
        .ok()?;
    let status = String::from_utf8_lossy(&status);
    let field = |key| status.lines().find_map(|line| line.strip_prefix(key));
    let pid = field("Tgid:\t")?.parse().ok()?;
    let comm = field("Name:\t")?.to_owned();
    let state = field("State:\t")?.chars().next()?;
    let wchan = fs::read_to_string(task.join("wchan"))
        .ok()
        .map(|channel| channel.trim().to_owned())
        .filter(|channel| !channel.is_empty() && channel != "0");
    Some(ScopeTask {
        pid,
        tid,
        comm,
        state,
        wchan,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_threads_in_nested_scopes_and_tolerates_exit() -> gang_testkit::TestResult {
        let root = tempfile::tempdir()?;
        let scope = root.path().join("scope");
        let proc = root.path().join("proc");
        let child = scope.join("child");
        fs::create_dir_all(&child)?;
        fs::write(scope.join("cgroup.threads"), "401\n402\n")?;
        fs::write(child.join("cgroup.threads"), "405\n")?;
        let sleeping = proc.join("401");
        fs::create_dir_all(&sleeping)?;
        fs::write(
            sleeping.join("status"),
            "Name:\tbwrap\nUmask:\t0022\nState:\tS (sleeping)\nTgid:\t401\n",
        )?;
        fs::write(sleeping.join("wchan"), "0")?;
        let blocked = proc.join("405");
        fs::create_dir(&blocked)?;
        fs::write(
            blocked.join("status"),
            "Name:\tlld worker\nUmask:\t0022\nState:\tD (disk sleep)\nTgid:\t403\n",
        )?;
        fs::write(blocked.join("wchan"), "io_schedule\n")?;

        let snapshot = ScopeTasks::read(&scope, &proc);
        assert!(snapshot.partial);
        assert_eq!(
            snapshot.tasks,
            [
                ScopeTask {
                    pid: NonZeroU32::new(401).unwrap(),
                    tid: NonZeroU32::new(401).unwrap(),
                    comm: "bwrap".into(),
                    state: 'S',
                    wchan: None,
                },
                ScopeTask {
                    pid: NonZeroU32::new(403).unwrap(),
                    tid: NonZeroU32::new(405).unwrap(),
                    comm: "lld worker".into(),
                    state: 'D',
                    wchan: Some("io_schedule".into()),
                },
            ]
        );
        Ok(())
    }

    #[test]
    fn marks_a_task_limit_as_partial() -> gang_testkit::TestResult {
        let root = tempfile::tempdir()?;
        let scope = root.path().join("scope");
        let proc = root.path().join("proc");
        fs::create_dir(&scope)?;
        let mut threads = String::new();
        for tid in 1..=MAX_TASKS + 1 {
            use std::fmt::Write as _;
            writeln!(&mut threads, "{tid}")?;
            let task = proc.join(tid.to_string());
            fs::create_dir_all(&task)?;
            fs::write(
                task.join("status"),
                format!("Name:\tworker\nState:\tR (running)\nTgid:\t{tid}\n"),
            )?;
        }
        fs::write(scope.join("cgroup.threads"), threads)?;
        let snapshot = ScopeTasks::read(&scope, &proc);
        assert!(snapshot.partial);
        assert_eq!(snapshot.tasks.len(), MAX_TASKS);
        Ok(())
    }
}
