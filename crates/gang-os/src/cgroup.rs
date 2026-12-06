//! cgroup v2 trees: which cgroup a process is in, and killing and removing a tree.
//!
//! Real kill and removal behavior is exercised by the Linux Gate 2 scenarios because it needs a
//! delegated cgroup v2 tree.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use gang_types::{Bytes, CpuWeight};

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

/// The files of a cgroup that bound its memory, each holding a byte count or `max`.
const MEMORY_LIMIT_FILES: [&str; 2] = ["memory.max", "memory.high"];

/// Why the memory limit of a cgroup could not be determined.
#[derive(Debug, thiserror::Error, gang_types::Fix)]
pub enum MemoryLimitError {
    /// A cgroup file could not be read.
    #[error(transparent)]
    #[fix("check that the cgroup filesystem is mounted and readable by this process")]
    Read(#[from] PathIo),

    /// A limit file holds neither `max` nor a byte count.
    #[error("{} holds {value:?}, neither a byte count nor `max`", .file.display())]
    #[fix("memory.max and memory.high hold a byte count or `max`; check the cgroup filesystem")]
    Malformed {
        /// The limit file.
        file: PathBuf,
        /// Its trimmed contents.
        value: String,
    },

    /// The cgroup state needed to decide whether a limit applies is missing.
    #[error("cannot determine the cgroup memory limit: {reason}")]
    #[fix("run in a cgroup v2 environment; missing: {reason}")]
    Unavailable {
        /// What is missing.
        reason: &'static str,
    },
}

/// The smallest finite `memory.max` or `memory.high` among `levels`, a cgroup and its ancestors.
/// `read(level, file)` returns the file's text, or `Ok(None)` when the file does not exist at that
/// level. `None` when every level reads `max` or lacks the files. A `0` limit is a real limit.
///
/// # Errors
///
/// Returns an error when `read` fails or a present file holds neither `max` nor a byte count.
pub fn smallest_memory_limit<'a>(
    levels: impl IntoIterator<Item = &'a Path>,
    mut read: impl FnMut(&Path, &str) -> io::Result<Option<String>>,
) -> Result<Option<u64>, MemoryLimitError> {
    let mut smallest: Option<u64> = None;
    for level in levels {
        for file in MEMORY_LIMIT_FILES {
            let text = read(level, file).map_err(PathIo::at("read", &level.join(file)))?;
            let Some(text) = text else {
                continue;
            };
            let value = text.trim();
            if value == "max" {
                continue;
            }
            let limit = value
                .parse::<u64>()
                .map_err(|_| MemoryLimitError::Malformed {
                    file: level.join(file),
                    value: value.to_owned(),
                })?;
            smallest = Some(smallest.map_or(limit, |current| current.min(limit)));
        }
    }
    Ok(smallest)
}

/// The memory the current process may use.
///
/// On Linux this is the smallest finite `memory.max` or `memory.high` of the process's cgroup and
/// every ancestor up to the unified root, read from `/proc/self/cgroup` and `/sys/fs/cgroup`.
/// Unknown state is an error, never "no limit":
///
/// - `/proc/self/cgroup` must be readable and have a `0::` line;
/// - the process's cgroup directory must exist (`0::/` is the namespace root itself);
/// - `cgroup.controllers` in that directory not listing `memory` means the controller is off, and
///   the result is `None`; listing it means the walk runs and `None` means no level sets a limit;
/// - where `cgroup.controllers` is absent (some container views), the controller counts as on when
///   a `memory.max` exists at any level, and the state is unavailable otherwise.
///
/// Other platforms have no cgroups, so the result is `None`.
///
/// # Errors
///
/// Returns an error when the cgroup state is unavailable per the rules above, or a cgroup file
/// cannot be read or parsed.
pub fn memory_limit() -> Result<Option<Bytes>, MemoryLimitError> {
    #[cfg(target_os = "linux")]
    {
        memory_limit_of(Path::new("/proc/self/cgroup"), Path::new(UNIFIED_ROOT))
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(None)
    }
}

/// [`memory_limit`] for the process whose cgroup file is `proc_cgroup`, with the unified
/// hierarchy mounted at `root`.
#[cfg(any(target_os = "linux", test))]
fn memory_limit_of(proc_cgroup: &Path, root: &Path) -> Result<Option<Bytes>, MemoryLimitError> {
    let text =
        fs::read_to_string(proc_cgroup).map_err(PathIo::at("read process cgroup", proc_cgroup))?;
    let Some(relative) = unified_path(&text) else {
        return Err(MemoryLimitError::Unavailable {
            reason: "no cgroup v2 line in /proc/self/cgroup",
        });
    };
    let relative = relative.trim_start_matches('/');
    let dir = if relative.is_empty() {
        root.to_path_buf()
    } else {
        root.join(relative)
    };
    fs::metadata(&dir).map_err(PathIo::at("find process cgroup", &dir))?;
    let controllers = crate::fs::read_to_string_optional(&dir.join("cgroup.controllers"))?;
    if let Some(controllers) = &controllers
        && !controllers.split_whitespace().any(|name| name == "memory")
    {
        return Ok(None);
    }
    let mut saw_memory_max = false;
    let limit = walk_memory_limit(&dir, root, &mut saw_memory_max)?;
    if controllers.is_none() && !saw_memory_max {
        return Err(MemoryLimitError::Unavailable {
            reason: "cgroup.controllers and every memory.max",
        });
    }
    Ok(limit.map(Bytes::new))
}

/// The smallest finite `memory.max` or `memory.high` from the cgroup directory `dir` up to and
/// including `root`; `None` when no level sets one.
///
/// # Errors
///
/// Returns an error when a present limit file cannot be read or parsed.
pub fn memory_limit_in(dir: &Path, root: &Path) -> Result<Option<Bytes>, MemoryLimitError> {
    let mut saw_memory_max = false;
    Ok(walk_memory_limit(dir, root, &mut saw_memory_max)?.map(Bytes::new))
}

/// Walks `dir` and its ancestors under `root` through the filesystem, noting in `saw_memory_max`
/// whether any level has a `memory.max` file.
fn walk_memory_limit(
    dir: &Path,
    root: &Path,
    saw_memory_max: &mut bool,
) -> Result<Option<u64>, MemoryLimitError> {
    let levels = dir.ancestors().take_while(|level| level.starts_with(root));
    smallest_memory_limit(levels, |level, file| {
        let text =
            crate::fs::read_to_string_optional(&level.join(file)).map_err(|error| error.source)?;
        *saw_memory_max |= file == "memory.max" && text.is_some();
        Ok(text)
    })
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
    use std::path::{Path, PathBuf};

    use gang_types::{Bytes, Fix as _};
    use tempfile::TempDir;

    use super::{
        MemoryLimitError, Removal, kill, kill_and_remove, memory_limit_in, memory_limit_of,
        of_process, remove_empty, unified_path,
    };

    /// Builds `base/root/a/b/c` and returns the temp guard, the root and the leaf.
    fn cgroup_tree() -> Result<(TempDir, PathBuf, PathBuf), Box<dyn std::error::Error>> {
        let base = tempfile::tempdir()?;
        let root = base.path().join("root");
        let leaf = root.join("a/b/c");
        std::fs::create_dir_all(&leaf)?;
        Ok((base, root, leaf))
    }

    fn set_limit(dir: &Path, value: &str) -> std::io::Result<()> {
        std::fs::write(dir.join("memory.max"), value)
    }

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

    #[test]
    fn no_memory_max_files_means_no_limit() -> Result<(), Box<dyn std::error::Error>> {
        let (_base, root, leaf) = cgroup_tree()?;
        assert_eq!(memory_limit_in(&leaf, &root)?, None);
        Ok(())
    }

    #[test]
    fn max_at_every_level_means_no_limit() -> Result<(), Box<dyn std::error::Error>> {
        let (_base, root, leaf) = cgroup_tree()?;
        set_limit(&root, "max\n")?;
        set_limit(leaf.parent().ok_or("leaf has no parent")?, "max\n")?;
        set_limit(&leaf, "max\n")?;
        assert_eq!(memory_limit_in(&leaf, &root)?, None);
        Ok(())
    }

    #[test]
    fn ancestor_limit_applies_to_leaf_at_max() -> Result<(), Box<dyn std::error::Error>> {
        let (_base, root, leaf) = cgroup_tree()?;
        let middle = leaf.parent().ok_or("leaf has no parent")?;
        set_limit(middle, "536870912")?;
        set_limit(&leaf, "max")?;
        assert_eq!(
            memory_limit_in(&leaf, &root)?,
            Some(Bytes::new(536_870_912))
        );
        Ok(())
    }

    #[test]
    fn smallest_limit_wins_whichever_level_holds_it() -> Result<(), Box<dyn std::error::Error>> {
        let (_base, root, leaf) = cgroup_tree()?;
        let ancestor = leaf.parent().ok_or("leaf has no parent")?.to_path_buf();
        set_limit(&leaf, "1073741824")?;
        set_limit(&ancestor, "536870912")?;
        assert_eq!(
            memory_limit_in(&leaf, &root)?,
            Some(Bytes::new(536_870_912))
        );
        set_limit(&leaf, "536870912")?;
        set_limit(&ancestor, "1073741824")?;
        assert_eq!(
            memory_limit_in(&leaf, &root)?,
            Some(Bytes::new(536_870_912))
        );
        Ok(())
    }

    #[test]
    fn trailing_newline_is_accepted_in_memory_max() -> Result<(), Box<dyn std::error::Error>> {
        let (_base, root, leaf) = cgroup_tree()?;
        set_limit(&leaf, "268435456\n")?;
        assert_eq!(
            memory_limit_in(&leaf, &root)?,
            Some(Bytes::new(268_435_456))
        );
        Ok(())
    }

    #[test]
    fn zero_is_a_real_limit_not_absence() -> Result<(), Box<dyn std::error::Error>> {
        let (_base, root, leaf) = cgroup_tree()?;
        set_limit(&leaf, "0\n")?;
        set_limit(leaf.parent().ok_or("leaf has no parent")?, "1024")?;
        assert_eq!(memory_limit_in(&leaf, &root)?, Some(Bytes::new(0)));
        Ok(())
    }

    #[test]
    fn limit_above_the_root_is_ignored() -> Result<(), Box<dyn std::error::Error>> {
        let (base, root, leaf) = cgroup_tree()?;
        set_limit(base.path(), "1024")?;
        assert_eq!(memory_limit_in(&leaf, &root)?, None);
        Ok(())
    }

    #[test]
    fn garbage_memory_max_errors_naming_its_file() -> Result<(), Box<dyn std::error::Error>> {
        let (_base, root, leaf) = cgroup_tree()?;
        set_limit(&leaf, "lots\n")?;
        let error = memory_limit_in(&leaf, &root).expect_err("garbage must not parse");
        let file = leaf.join("memory.max");
        assert!(
            error.to_string().contains(&file.display().to_string()),
            "error should name {}, got {error}",
            file.display()
        );
        Ok(())
    }

    #[test]
    fn smaller_memory_high_wins_and_max_or_absent_high_is_ignored()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_base, root, leaf) = cgroup_tree()?;
        set_limit(&leaf, "1048576")?;
        std::fs::write(leaf.join("memory.high"), "524288\n")?;
        assert_eq!(memory_limit_in(&leaf, &root)?, Some(Bytes::new(524_288)));

        std::fs::write(leaf.join("memory.high"), "max\n")?;
        assert_eq!(memory_limit_in(&leaf, &root)?, Some(Bytes::new(1_048_576)));

        std::fs::remove_file(leaf.join("memory.high"))?;
        assert_eq!(memory_limit_in(&leaf, &root)?, Some(Bytes::new(1_048_576)));
        Ok(())
    }

    /// A fake `/proc/self/cgroup` with `unified` as its text, and the unified root next to it.
    struct ProcessTree {
        _base: TempDir,
        proc_cgroup: PathBuf,
        root: PathBuf,
    }

    fn process_tree(unified: &str) -> Result<ProcessTree, Box<dyn std::error::Error>> {
        let base = tempfile::tempdir()?;
        let root = base.path().join("root");
        std::fs::create_dir_all(root.join("a/b"))?;
        let proc_cgroup = base.path().join("cgroup");
        std::fs::write(&proc_cgroup, unified)?;
        Ok(ProcessTree {
            _base: base,
            proc_cgroup,
            root,
        })
    }

    #[test]
    fn controller_listing_memory_applies_the_ancestor_limit()
    -> Result<(), Box<dyn std::error::Error>> {
        let tree = process_tree("0::/a/b\n")?;
        std::fs::write(
            tree.root.join("a/b/cgroup.controllers"),
            "cpu memory pids\n",
        )?;
        set_limit(&tree.root.join("a"), "4096")?;
        assert_eq!(
            memory_limit_of(&tree.proc_cgroup, &tree.root)?,
            Some(Bytes::new(4096))
        );
        Ok(())
    }

    #[test]
    fn namespaced_root_view_reads_limits_at_the_root_itself()
    -> Result<(), Box<dyn std::error::Error>> {
        let tree = process_tree("0::/\n")?;
        std::fs::write(tree.root.join("cgroup.controllers"), "memory\n")?;
        set_limit(&tree.root, "8192")?;
        assert_eq!(
            memory_limit_of(&tree.proc_cgroup, &tree.root)?,
            Some(Bytes::new(8192))
        );
        Ok(())
    }

    #[test]
    fn process_cgroup_file_without_a_unified_line_is_unavailable()
    -> Result<(), Box<dyn std::error::Error>> {
        let tree = process_tree("1:name=systemd:/a\n")?;
        let error = memory_limit_of(&tree.proc_cgroup, &tree.root)
            .expect_err("no 0:: line must not read as no limit");
        assert!(
            matches!(error, MemoryLimitError::Unavailable { .. }),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn missing_process_cgroup_file_or_directory_is_an_error()
    -> Result<(), Box<dyn std::error::Error>> {
        let tree = process_tree("0::/a/missing\n")?;
        let error = memory_limit_of(&tree.proc_cgroup, &tree.root)
            .expect_err("a missing cgroup directory must not read as no limit");
        assert!(matches!(error, MemoryLimitError::Read(_)), "{error}");

        let error = memory_limit_of(&tree.root.join("no-such-file"), &tree.root)
            .expect_err("a missing /proc file must not read as no limit");
        assert!(matches!(error, MemoryLimitError::Read(_)), "{error}");
        Ok(())
    }

    #[test]
    fn controllers_without_memory_means_the_limit_is_genuinely_off()
    -> Result<(), Box<dyn std::error::Error>> {
        let tree = process_tree("0::/a/b\n")?;
        std::fs::write(tree.root.join("a/b/cgroup.controllers"), "cpu pids\n")?;
        assert_eq!(memory_limit_of(&tree.proc_cgroup, &tree.root)?, None);
        Ok(())
    }

    #[test]
    fn controller_on_with_no_limit_anywhere_is_no_limit() -> Result<(), Box<dyn std::error::Error>>
    {
        let tree = process_tree("0::/a/b\n")?;
        std::fs::write(tree.root.join("a/b/cgroup.controllers"), "memory\n")?;
        set_limit(&tree.root.join("a"), "max")?;
        assert_eq!(memory_limit_of(&tree.proc_cgroup, &tree.root)?, None);
        Ok(())
    }

    #[test]
    fn absent_controllers_file_needs_a_memory_max_somewhere()
    -> Result<(), Box<dyn std::error::Error>> {
        let tree = process_tree("0::/a/b\n")?;
        let error = memory_limit_of(&tree.proc_cgroup, &tree.root)
            .expect_err("no controllers file and no memory.max is unknown state");
        assert!(
            matches!(error, MemoryLimitError::Unavailable { .. }),
            "{error}"
        );

        set_limit(&tree.root.join("a"), "2048")?;
        assert_eq!(
            memory_limit_of(&tree.proc_cgroup, &tree.root)?,
            Some(Bytes::new(2048))
        );
        Ok(())
    }

    #[test]
    fn malformed_limit_is_a_malformed_error_with_an_accurate_fix()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_base, root, leaf) = cgroup_tree()?;
        set_limit(&leaf, "lots\n")?;
        let error = memory_limit_in(&leaf, &root).expect_err("garbage must not parse");
        assert!(
            matches!(&error, MemoryLimitError::Malformed { value, .. } if value == "lots"),
            "{error}"
        );
        let fix = error.fix().ok_or("malformed limit has no fix")?;
        assert!(fix.contains("byte count"), "{fix}");
        assert!(!fix.contains("readable"), "{fix}");
        Ok(())
    }
}
