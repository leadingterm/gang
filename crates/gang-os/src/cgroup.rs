//! cgroup v2 trees: which cgroup a process is in, and killing and removing a tree.
//!
//! Real kill and removal behavior is exercised by the Linux Gate 2 scenarios because it needs a
//! delegated cgroup v2 tree.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use gang_types::CpuWeight;

use crate::PathIo;
pub use crate::scope_tasks::{SampleDetail, ScopeTask, ScopeTasks, TaskStack, scope_tasks};

/// Root of the unified cgroup v2 hierarchy.
const UNIFIED_ROOT: &str = "/sys/fs/cgroup";

/// The outcome of removing a cgroup tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Removal {
    /// This operation removed the root of the tree.
    Removed,
    /// The root was already gone, including when another reaper removed it first.
    Absent,
    /// A directory of the tree still holds processes: they were sent SIGKILL and the kernel has
    /// not finished reaping them. Call again later.
    Busy,
}

/// The cgroup v2 directory process `pid` is in: the `0::<path>` line of `/proc/<pid>/cgroup`
/// joined under `/sys/fs/cgroup`. `None` when the process is gone or the host has no unified
/// hierarchy line (including hosts without `/proc`).
///
/// # Errors
///
/// Returns an error when the process cgroup file cannot be read for a reason other than absence.
pub fn of_process(pid: u32) -> Result<Option<PathBuf>, PathIo> {
    let path = PathBuf::from(format!("/proc/{pid}/cgroup"));
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(PathIo::new("read process cgroup", &path, error)),
    };
    Ok(unified_path(&text).map(|rel| Path::new(UNIFIED_ROOT).join(rel.trim_start_matches('/'))))
}

/// Finds the unified hierarchy path in the contents of a process cgroup file.
fn unified_path(text: &str) -> Option<&str> {
    text.lines().find_map(|line| line.strip_prefix("0::"))
}

/// Kills every process of the cgroup tree at `dir`. After a successful kill, raises its CPU
/// weight to at least gate weight on a best-effort basis.
///
/// # Errors
///
/// Returns an error if `cgroup.kill` cannot be opened or written.
pub fn kill(dir: &Path) -> Result<(), PathIo> {
    let kill_file = dir.join("cgroup.kill");
    write_control(&kill_file, "1").map_err(PathIo::at("kill cgroup", &kill_file))?;
    if let Err(error) = boost(dir) {
        tracing::warn!(cgroup = %dir.display(), %error, "cannot boost killed scope CPU weight");
    }
    Ok(())
}

fn boost(dir: &Path) -> io::Result<()> {
    let path = dir.join("cpu.weight");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let weight: CpuWeight = text.trim().parse().map_err(io::Error::other)?;
    if weight < CpuWeight::GATE {
        write_control(&path, &CpuWeight::GATE.to_string())?;
    }
    Ok(())
}

fn write_control(path: &Path, value: &str) -> io::Result<()> {
    fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .write_all(value.as_bytes())
}

/// Kills and boosts the cgroup tree at `dir`, then removes its directories, deepest first.
/// A missing tree returns [`Removal::Absent`].
///
/// On kernels without `cgroup.kill`, removal is still attempted, but processes are not killed.
///
/// # Errors
///
/// Returns an error if killing processes, enumerating the tree, or removing a directory fails,
/// except when the relevant path is missing or removal reports a busy directory.
pub fn kill_and_remove(dir: &Path) -> Result<Removal, PathIo> {
    if let Err(error) = kill(dir)
        && !error.is_not_found()
    {
        return Err(error);
    }
    remove_empty(dir)
}

/// Removes child cgroups before their parent without submitting a kill. The kernel rejects
/// removal of a populated cgroup; this returns [`Removal::Busy`] in that case.
///
/// # Errors
///
/// Returns an error when enumeration or removal fails for reasons other than absence or a
/// busy cgroup.
pub fn remove_empty(dir: &Path) -> Result<Removal, PathIo> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Removal::Absent),
        Err(error) => return Err(PathIo::new("read cgroup", dir, error)),
    };
    for entry in entries {
        let entry = entry.map_err(PathIo::at("read cgroup", dir))?;
        let path = entry.path();
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(PathIo::new("read cgroup", &path, error)),
        };
        if file_type.is_dir() && remove_empty(&path)? == Removal::Busy {
            return Ok(Removal::Busy);
        }
    }
    match fs::remove_dir(dir) {
        Ok(()) => Ok(Removal::Removed),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Removal::Absent),
        Err(error) if error.kind() == io::ErrorKind::ResourceBusy => Ok(Removal::Busy),
        Err(error) => Err(PathIo::new("remove cgroup", dir, error)),
    }
}

#[cfg(test)]
mod tests {
    use super::{Removal, kill, kill_and_remove, of_process, remove_empty, unified_path};

    #[test]
    fn remove_empty_reaps_nested_scopes_but_preserves_the_pool() -> gang_testkit::TestResult {
        let pool = tempfile::tempdir()?;
        let scope = pool.path().join("scope");
        std::fs::create_dir_all(scope.join("child/grandchild"))?;
        std::fs::create_dir(scope.join("sibling"))?;

        assert_eq!(remove_empty(&scope)?, Removal::Removed);
        assert!(!scope.exists());
        assert!(pool.path().is_dir());
        assert_eq!(remove_empty(&scope)?, Removal::Absent);
        Ok(())
    }

    #[test]
    fn successful_kill_boosts_scope_to_gate_weight() -> gang_testkit::TestResult {
        let scope = tempfile::tempdir()?;
        let kill = scope.path().join("cgroup.kill");
        let weight = scope.path().join("cpu.weight");
        std::fs::write(&kill, "0")?;
        std::fs::write(&weight, "0020")?;
        let _ = kill_and_remove(scope.path());
        assert_eq!(std::fs::read_to_string(kill)?, "1");
        assert_eq!(std::fs::read_to_string(weight)?, "1000");
        Ok(())
    }

    #[test]
    fn kill_preserves_weight_above_gate() -> gang_testkit::TestResult {
        let scope = tempfile::tempdir()?;
        let kill_file = scope.path().join("cgroup.kill");
        let weight = scope.path().join("cpu.weight");
        std::fs::write(&kill_file, "0")?;
        std::fs::write(&weight, "4000")?;
        kill(scope.path())?;
        assert_eq!(std::fs::read_to_string(kill_file)?, "1");
        assert_eq!(std::fs::read_to_string(weight)?, "4000");
        Ok(())
    }

    #[test]
    fn absent_cpu_controller_does_not_turn_a_kill_into_failure() -> gang_testkit::TestResult {
        let scope = tempfile::tempdir()?;
        std::fs::write(scope.path().join("cgroup.kill"), "0")?;
        kill(scope.path())?;
        assert_eq!(
            std::fs::read_to_string(scope.path().join("cgroup.kill"))?,
            "1"
        );
        assert!(!scope.path().join("cpu.weight").exists());
        Ok(())
    }

    #[test]
    fn parses_unified_hierarchy() {
        assert_eq!(
            unified_path("0::/user.slice/a.scope\n"),
            Some("/user.slice/a.scope")
        );
        assert_eq!(unified_path("1:name=systemd:/x\n"), None);
        assert_eq!(unified_path(""), None);
    }

    #[test]
    fn missing_tree_is_not_attributed_to_this_reaper() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        assert_eq!(
            kill_and_remove(&dir.path().join("missing"))?,
            Removal::Absent
        );
        Ok(())
    }

    #[test]
    fn missing_process_has_no_cgroup() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(of_process(u32::MAX)?, None);
        Ok(())
    }
}
