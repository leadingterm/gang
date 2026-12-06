//! Bounded Linux task diagnostics for a cgroup that did not drain.

use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read};
use std::num::NonZeroU32;
use std::path::Path;

use rustix::fd::OwnedFd;
use rustix::fs::{Mode, OFlags};

const MAX_SCOPES: usize = 32;
const MAX_TASKS: usize = 16;
const STATUS_PREFIX_BYTES: u64 = 1024;
const MAX_WCHAN_BYTES: u64 = 256;
const MAX_STACK_BYTES: u64 = 2048;
const MAX_PROCS_BYTES: u64 = 64 * 1024;

/// How much of each task a sample reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleDetail {
    /// Identity, state and wait channel.
    Tasks,
    /// Also the kernel stack of each task, which needs privilege and is read at most 2 KiB deep.
    TasksWithStacks,
}

/// The kernel stack of a sampled thread, from `/proc/<tid>/stack`.
#[derive(Debug, PartialEq, Eq)]
pub enum TaskStack {
    /// The first 2 KiB of the stack.
    Captured(String),
    /// The stack could not be read, for example without privilege or on a kernel without stack
    /// traces. Carries the reason.
    Unreadable(String),
}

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
    /// Kernel stack, when the sample asked for it.
    pub stack: Option<TaskStack>,
}

/// Diagnostic sample of a cgroup and its descendants. Nothing here determines attempt success.
#[derive(Debug, Default)]
pub struct ScopeTasks {
    /// Task records available when sampled.
    pub tasks: Vec<ScopeTask>,
    /// A read failed, a task disappeared, or a sampling limit was reached.
    pub partial: bool,
    /// Lines in the scope's own `cgroup.procs` (its first 64 KiB), if readable.
    pub procs: Option<usize>,
    /// The `populated` flag of the scope's `cgroup.events`, if readable.
    pub populated: Option<bool>,
}

/// Samples up to 16 threads from up to 32 cgroups, tolerating concurrent task exit.
#[must_use]
pub fn scope_tasks(scope: &Path, detail: SampleDetail) -> ScopeTasks {
    ScopeTasks::read(scope, Path::new("/proc"), detail)
}

impl ScopeTasks {
    fn read(scope: &Path, proc_root: &Path, detail: SampleDetail) -> Self {
        let mut snapshot = Self {
            procs: count_procs(scope),
            populated: read_populated(scope),
            ..Self::default()
        };
        let mut groups = vec![scope.to_path_buf()];
        let mut discovered = 1;
        let mut examined = 0;
        'groups: while let Some(group) = groups.pop() {
            let membership = group.join("cgroup.threads");
            if let Ok(file) = File::open(&membership) {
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
                    if let Some(task) =
                        tid.and_then(|tid| read_task(proc_root, &membership, tid, detail))
                    {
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

fn read_task(
    proc_root: &Path,
    membership: &Path,
    tid: NonZeroU32,
    detail: SampleDetail,
) -> Option<ScopeTask> {
    let task = rustix::fs::open(
        proc_root.join(tid.to_string()),
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .ok()?;
    if !contains_thread(membership, tid).ok()? {
        return None;
    }
    let status = read_task_file(&task, "status", STATUS_PREFIX_BYTES).ok()?;
    let status = String::from_utf8_lossy(&status);
    let field = |key| status.lines().find_map(|line| line.strip_prefix(key));
    let pid = field("Tgid:\t")?.parse().ok()?;
    let comm = field("Name:\t")?.to_owned();
    let state = field("State:\t")?.chars().next()?;
    if matches!(state, 'Z' | 'X' | 'x') {
        return None;
    }
    let wchan = match read_task_file(&task, "wchan", MAX_WCHAN_BYTES) {
        Ok(bytes) => {
            let channel = String::from_utf8_lossy(&bytes);
            let channel = channel.trim();
            (!channel.is_empty() && channel != "0").then(|| channel.to_owned())
        }
        Err(error) => {
            if error.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error())
                || (error.kind() == io::ErrorKind::NotFound
                    && !contains_thread(membership, tid).ok()?)
            {
                return None;
            }
            None
        }
    };
    let stack = (detail == SampleDetail::TasksWithStacks).then(|| read_stack(&task));
    Some(ScopeTask {
        pid,
        tid,
        comm,
        state,
        wchan,
        stack,
    })
}

fn read_stack(task: &OwnedFd) -> TaskStack {
    match read_task_file(task, "stack", MAX_STACK_BYTES) {
        Ok(bytes) if bytes.is_empty() => TaskStack::Unreadable("empty".into()),
        Ok(bytes) => TaskStack::Captured(String::from_utf8_lossy(&bytes).trim_end().to_owned()),
        Err(error) => TaskStack::Unreadable(error.to_string()),
    }
}

fn count_procs(scope: &Path) -> Option<usize> {
    let file = File::open(scope.join("cgroup.procs")).ok()?;
    let mut bytes = Vec::new();
    file.take(MAX_PROCS_BYTES).read_to_end(&mut bytes).ok()?;
    Some(
        bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .count(),
    )
}

fn read_populated(scope: &Path) -> Option<bool> {
    let events = fs::read_to_string(scope.join("cgroup.events")).ok()?;
    let flag = events
        .lines()
        .find_map(|line| line.strip_prefix("populated "))?;
    Some(flag.trim() == "1")
}

fn contains_thread(membership: &Path, tid: NonZeroU32) -> io::Result<bool> {
    Ok(BufReader::new(File::open(membership)?)
        .lines()
        .take(MAX_TASKS)
        .any(|line| line.is_ok_and(|line| line.parse() == Ok(tid))))
}

fn read_task_file(task: &OwnedFd, name: &str, limit: u64) -> io::Result<Vec<u8>> {
    let file = rustix::fs::openat(task, name, OFlags::RDONLY | OFlags::CLOEXEC, Mode::empty())?;
    let mut bytes = Vec::new();
    File::from(file).take(limit).read_to_end(&mut bytes)?;
    Ok(bytes)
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
        fs::write(scope.join("cgroup.threads"), "401\n402\n403\n404\n")?;
        fs::write(child.join("cgroup.threads"), "405\n")?;
        let sleeping = proc.join("401");
        fs::create_dir_all(&sleeping)?;
        fs::write(
            sleeping.join("status"),
            "Name:\tbwrap\nUmask:\t0022\nState:\tS (sleeping)\nTgid:\t401\n",
        )?;
        fs::write(sleeping.join("wchan"), "0")?;
        let no_wchan = proc.join("402");
        fs::create_dir(&no_wchan)?;
        fs::write(
            no_wchan.join("status"),
            "Name:\tno wchan\nState:\tR (running)\nTgid:\t402\n",
        )?;
        let zombie = proc.join("404");
        fs::create_dir(&zombie)?;
        fs::write(
            zombie.join("status"),
            "Name:\texited\nState:\tZ (zombie)\nTgid:\t404\n",
        )?;
        fs::write(zombie.join("wchan"), "0")?;
        let blocked = proc.join("405");
        fs::create_dir(&blocked)?;
        fs::write(
            blocked.join("status"),
            "Name:\tlld worker\nUmask:\t0022\nState:\tD (disk sleep)\nTgid:\t403\n",
        )?;
        fs::write(blocked.join("wchan"), "io_schedule\n")?;

        assert!(
            read_task(
                &proc,
                &scope.join("cgroup.threads"),
                NonZeroU32::new(405).unwrap(),
                SampleDetail::Tasks,
            )
            .is_none()
        );
        let snapshot = ScopeTasks::read(&scope, &proc, SampleDetail::Tasks);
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
                    stack: None,
                },
                ScopeTask {
                    pid: NonZeroU32::new(402).unwrap(),
                    tid: NonZeroU32::new(402).unwrap(),
                    comm: "no wchan".into(),
                    state: 'R',
                    wchan: None,
                    stack: None,
                },
                ScopeTask {
                    pid: NonZeroU32::new(403).unwrap(),
                    tid: NonZeroU32::new(405).unwrap(),
                    comm: "lld worker".into(),
                    state: 'D',
                    wchan: Some("io_schedule".into()),
                    stack: None,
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
            fs::write(task.join("wchan"), "0")?;
        }
        fs::write(scope.join("cgroup.threads"), threads)?;
        let snapshot = ScopeTasks::read(&scope, &proc, SampleDetail::Tasks);
        assert!(snapshot.partial);
        assert_eq!(snapshot.tasks.len(), MAX_TASKS);
        Ok(())
    }

    /// A fake proc root with one task `tid` of `scope`, whose `stack` file is `stack` if given.
    fn fake_task(
        root: &Path,
        tid: u32,
        wchan: &str,
        stack: Option<&[u8]>,
    ) -> gang_testkit::TestResult<(std::path::PathBuf, std::path::PathBuf)> {
        let scope = root.join("scope");
        let proc = root.join("proc");
        fs::create_dir_all(&scope)?;
        let task = proc.join(tid.to_string());
        fs::create_dir_all(&task)?;
        fs::write(scope.join("cgroup.threads"), format!("{tid}\n"))?;
        fs::write(
            task.join("status"),
            format!("Name:\tpostgres\nState:\tD (disk sleep)\nTgid:\t{tid}\n"),
        )?;
        fs::write(task.join("wchan"), wchan)?;
        if let Some(stack) = stack {
            fs::write(task.join("stack"), stack)?;
        }
        Ok((scope, proc))
    }

    #[test]
    fn captures_the_wait_channel_and_kernel_stack_through_the_task_handle()
    -> gang_testkit::TestResult {
        let root = tempfile::tempdir()?;
        let (scope, proc) = fake_task(
            root.path(),
            501,
            "do_exit",
            Some(b"[<0>] shm_destroy+0x10/0x40\n[<0>] do_exit+0x2f0/0x9a0\n"),
        )?;

        let snapshot = ScopeTasks::read(&scope, &proc, SampleDetail::TasksWithStacks);

        let [task] = snapshot.tasks.as_slice() else {
            return Err(format!("expected one task, got {snapshot:?}").into());
        };
        assert_eq!(task.wchan.as_deref(), Some("do_exit"));
        assert_eq!(
            task.stack,
            Some(TaskStack::Captured(
                "[<0>] shm_destroy+0x10/0x40\n[<0>] do_exit+0x2f0/0x9a0".into()
            ))
        );
        Ok(())
    }

    #[test]
    fn reads_stacks_only_when_asked() -> gang_testkit::TestResult {
        let root = tempfile::tempdir()?;
        let (scope, proc) = fake_task(root.path(), 501, "0", Some(b"[<0>] do_exit\n"))?;

        let snapshot = ScopeTasks::read(&scope, &proc, SampleDetail::Tasks);

        assert_eq!(snapshot.tasks.len(), 1);
        assert_eq!(snapshot.tasks[0].stack, None);
        Ok(())
    }

    #[test]
    fn bounds_each_stack_to_two_kibibytes() -> gang_testkit::TestResult {
        let root = tempfile::tempdir()?;
        let deep = "[<0>] frame+0x1/0x2\n".repeat(1000);
        let (scope, proc) = fake_task(root.path(), 501, "0", Some(deep.as_bytes()))?;

        let snapshot = ScopeTasks::read(&scope, &proc, SampleDetail::TasksWithStacks);

        let Some(TaskStack::Captured(stack)) = &snapshot.tasks[0].stack else {
            return Err(format!("expected a captured stack, got {snapshot:?}").into());
        };
        assert_eq!(stack.len() as u64, MAX_STACK_BYTES);
        Ok(())
    }

    #[test]
    fn an_unreadable_stack_keeps_the_task_and_says_why() -> gang_testkit::TestResult {
        for stack in [None, Some(b"".as_slice())] {
            let root = tempfile::tempdir()?;
            let (scope, proc) = fake_task(root.path(), 501, "do_exit", stack)?;

            let snapshot = ScopeTasks::read(&scope, &proc, SampleDetail::TasksWithStacks);

            assert!(!snapshot.partial, "an unreadable stack is not a lost task");
            let [task] = snapshot.tasks.as_slice() else {
                return Err(format!("expected one task, got {snapshot:?}").into());
            };
            assert_eq!(task.wchan.as_deref(), Some("do_exit"));
            let Some(TaskStack::Unreadable(reason)) = &task.stack else {
                return Err(format!("expected an unreadable stack, got {task:?}").into());
            };
            assert!(!reason.is_empty());
        }
        Ok(())
    }

    #[test]
    fn reports_the_scope_process_count_and_populated_flag() -> gang_testkit::TestResult {
        let root = tempfile::tempdir()?;
        let (scope, proc) = fake_task(root.path(), 501, "0", None)?;
        let unread = ScopeTasks::read(&scope, &proc, SampleDetail::Tasks);
        assert_eq!((unread.procs, unread.populated), (None, None));

        fs::write(scope.join("cgroup.procs"), "501\n502\n")?;
        fs::write(scope.join("cgroup.events"), "populated 1\nfrozen 0\n")?;
        let populated = ScopeTasks::read(&scope, &proc, SampleDetail::Tasks);
        assert_eq!(
            (populated.procs, populated.populated),
            (Some(2), Some(true))
        );

        fs::write(scope.join("cgroup.procs"), "")?;
        fs::write(scope.join("cgroup.events"), "populated 0\nfrozen 0\n")?;
        let empty = ScopeTasks::read(&scope, &proc, SampleDetail::Tasks);
        assert_eq!((empty.procs, empty.populated), (Some(0), Some(false)));
        Ok(())
    }
}
