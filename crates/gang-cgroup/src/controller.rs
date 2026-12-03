//! The cgroup v2 protocol: how the worker and its actions are arranged under the delegated subtree.
//!
//! Under the subtree `S` the worker was started in, the worker lives in the leaf `S/worker` and
//! every action in a pool named for the worker's incarnation under `S/actions`. cgroup v2 allows processes only in
//! leaves, so the worker must leave `S` before controllers can be enabled for `S`'s children.
//!
//! An action runs in three steps. [`Controller::enter`] creates its scope and applies the limits;
//! the caller never enters the scope, so a kernel OOM kill of the scope never ends the caller. The
//! sandbox then starts its first process through the launcher, the `gang-join` trampoline, which
//! moves itself into the scope before it executes anything. [`Controller::leave`] reads usage;
//! the worker has owned reclamation since scope publication, which precedes creation.
use std::ffi::{OsStr, OsString};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use gang_clock::Clock;
use gang_spi::{
    ACTION_CGROUP_ROOT, ACTION_POOL_PREFIX, ActionLimits, ActionMemoryPool, ActionScope,
    ActionTaskScopes, ActionUsage,
};
use gang_types::{Bytes, CpuWeight, NonZeroBytes};

use crate::config::{CgroupConfig, Delegation};
use crate::errors::CgroupError;
use crate::fs::{
    CONTROLLERS, CPU_MAX, CPU_STAT, CPU_WEIGHT, Cgroupfs, EVENTS, KILL, MEMBERSHIP_FILE,
    MEMINFO_FILE, MEMORY_EVENTS, MEMORY_MAX, MEMORY_OOM_GROUP, MEMORY_PEAK, MEMORY_SWAP_MAX,
    PIDS_MAX, PROCS, SUBTREE_CONTROL,
};
use crate::limits::KernelLimits;
use crate::parse;
use crate::worker_tasks;

/// The leaf the worker moves into.
const WORKER_LEAF: &str = "worker";
/// The controllers the limits need; each must be delegated to the worker's subtree.
const REQUIRED_CONTROLLERS: [&str; 3] = ["cpu", "memory", "pids"];
/// The `subtree_control` value enabling every controller in [`REQUIRED_CONTROLLERS`].
/// Keep this in the same order as that list.
const ENABLE_CONTROLLERS: &str = "+cpu +memory +pids";

/// Numbers the scopes created in this process, so their names stay distinct.
static SERIAL: AtomicU64 = AtomicU64::new(0);

/// The cgroup scope of one running action.
///
/// `enter` creates it and returns it; `leave` takes it back. It holds the action's cgroup and the
/// launcher that starts a process inside that cgroup.
#[derive(Debug)]
pub struct CgroupScope {
    /// The action's cgroup, relative to the cgroup root.
    pub(crate) cgroup: PathBuf,
    /// The `gang-join` link followed by the scope's absolute directory: starts a process inside
    /// `cgroup`.
    launcher: Box<[OsString]>,
    /// Absolute path used for memory accounting by the worker.
    memory_cgroup: PathBuf,
}

impl ActionScope for CgroupScope {
    fn launcher(&self) -> &[OsString] {
        &self.launcher
    }

    fn memory_cgroup(&self) -> Option<PathBuf> {
        Some(self.memory_cgroup.clone())
    }
}

/// Arranges the worker and its actions on a cgroup filesystem.
#[derive(Debug)]
pub(crate) struct Controller<F, C> {
    pub(crate) fs: Arc<F>,
    pub(crate) clock: C,
    config: CgroupConfig,
    /// The absolute path of the `gang-join` link that starts each action's processes in its scope.
    join: PathBuf,
    /// Source of the serials that make the names of this controller's scopes distinct.
    serial: &'static AtomicU64,
}

impl<F: Cgroupfs + 'static, C: Clock> Controller<F, C> {
    /// Arranges the actions on `fs`, waits on `clock`, and takes its limits from `config`.
    /// `join` is the absolute path of the `gang-join` link that starts each action's processes
    /// inside its scope.
    pub(crate) fn new(fs: F, clock: C, config: CgroupConfig, join: PathBuf) -> Self {
        Self {
            fs: Arc::new(fs),
            clock,
            config,
            join,
            serial: &SERIAL,
        }
    }

    /// Uses `serial` for scope names instead of the process-wide counter.
    #[cfg(test)]
    pub(crate) fn with_serial(mut self, serial: &'static AtomicU64) -> Self {
        self.serial = serial;
        self
    }

    /// Checks that the subtree is delegated (unless the config trusts the operator) and has the
    /// controllers and kernel features the limits need, moves the worker into its leaf, enables
    /// the controllers for the actions, and disposes of the scopes a previous worker left behind.
    /// Safe to repeat from the worker's leaf.
    pub(crate) async fn prepare(&self, reserve: Bytes) -> Result<ActionMemoryPool, CgroupError> {
        let own = self.own_cgroup()?;
        let subtree = worker_subtree(&own).unwrap_or(&own);
        delegated(subtree)?;
        if self.config.delegation == Delegation::SystemdMarker {
            let is_delegated = self
                .fs
                .delegated(subtree)
                .map_err(CgroupError::io(subtree))?;
            if !is_delegated {
                return Err(CgroupError::NotDelegated {
                    cgroup: subtree.to_owned(),
                });
            }
        }
        self.require_controllers(subtree)?;
        let effective = self.effective_memory(subtree)?;
        if reserve.get() >= effective {
            return Err(CgroupError::ReserveTooLarge {
                reserve: reserve.get(),
                effective,
            });
        }

        let worker = subtree.join(WORKER_LEAF);
        let owner = self.current_creator()?;
        let action_root = subtree.join(ACTION_CGROUP_ROOT);
        let actions = action_root.join(pool_name(owner));
        self.create_if_missing(&worker)?;
        self.move_here(&worker)?;
        self.write(subtree, SUBTREE_CONTROL, ENABLE_CONTROLLERS)?;
        worker_tasks::reset(self.fs.as_ref(), &worker)?;
        self.create_if_missing(&action_root)?;
        self.write(&action_root, SUBTREE_CONTROL, ENABLE_CONTROLLERS)?;
        for stale in self.children(&action_root)? {
            if stale == actions {
                continue;
            }
            if let Some(owner) = pool_owner(&stale).or_else(|| parse::scope_creator(&stale)) {
                if self.fs.process_start(owner.pid) == Some(owner.start) {
                    return Err(CgroupError::ForeignPool { pool: stale });
                }
                self.dispose(&stale).await?;
            }
        }
        self.remove_legacy_pool_limits(&action_root)?;
        self.create_if_missing(&actions)?;
        let sibling_weight = CpuWeight::WORKER.get().to_string();
        self.write(&worker, CPU_WEIGHT, &sibling_weight)?;
        self.write(&action_root, CPU_WEIGHT, &sibling_weight)?;
        self.write(&actions, SUBTREE_CONTROL, ENABLE_CONTROLLERS)?;

        if !self.fs.has_file(&actions, KILL) {
            return Err(CgroupError::MissingKernelFeature { file: KILL });
        }
        let capacity = self.configure_pool_memory(&actions, effective - reserve.get())?;

        let fs = Arc::clone(&self.fs);
        Ok(ActionMemoryPool {
            cgroup: self.fs.absolute(&actions),
            capacity,
            cleanup: self.config.cleanup,
            completion_drain: self
                .config
                .completion_drain_timeout
                .get()
                .min(self.config.removal_timeout),
            removal_poll: self.config.removal_poll_interval,
            task_scopes: Some(ActionTaskScopes::new(
                crate::cgroup::GUARDIAN_TASKS,
                self.config.max_pids,
                move |ceiling| {
                    worker_tasks::enforce(fs.as_ref(), &worker, ceiling).map_err(Into::into)
                },
            )),
        })
    }

    fn configure_pool_memory(
        &self,
        actions: &Path,
        limit: u64,
    ) -> Result<NonZeroBytes, CgroupError> {
        self.write(actions, MEMORY_MAX, &limit.to_string())?;
        self.write(actions, MEMORY_OOM_GROUP, "0")?;
        if self.fs.has_file(actions, MEMORY_SWAP_MAX) {
            self.write(
                actions,
                MEMORY_SWAP_MAX,
                &self.config.swap_max.get().to_string(),
            )?;
        } else {
            tracing::warn!(
                pool = %actions.display(),
                swap_max_bytes = self.config.swap_max.get(),
                "kernel does not expose cgroup swap accounting; pool swap limit is not enforced"
            );
        }
        let capacity_text = self.read(actions, MEMORY_MAX)?;
        capacity_text
            .trim()
            .parse::<u64>()
            .ok()
            .and_then(|value| NonZeroBytes::new(Bytes::new(value)))
            .ok_or(CgroupError::Malformed {
                what: MEMORY_MAX,
                content: capacity_text,
            })
    }

    fn remove_legacy_pool_limits(&self, action_root: &Path) -> Result<(), CgroupError> {
        for file in [MEMORY_MAX, MEMORY_SWAP_MAX] {
            if self.fs.has_file(action_root, file) && self.read(action_root, file)?.trim() != "max"
            {
                self.write(action_root, file, "max")?;
            }
        }
        Ok(())
    }

    fn effective_memory(&self, subtree: &Path) -> Result<u64, CgroupError> {
        let meminfo = self
            .fs
            .meminfo()
            .map_err(CgroupError::io(Path::new(MEMINFO_FILE)))?;
        let mut effective = meminfo
            .lines()
            .find_map(|line| {
                let mut fields = line.split_whitespace();
                match (fields.next(), fields.next(), fields.next(), fields.next()) {
                    (Some("MemTotal:"), Some(value), Some("kB"), None) => {
                        value.parse::<u64>().ok()?.checked_mul(1024)
                    }
                    _ => None,
                }
            })
            .ok_or(CgroupError::Malformed {
                what: MEMINFO_FILE,
                content: meminfo,
            })?;
        for ancestor in subtree.ancestors() {
            let text = match self.fs.read(ancestor, MEMORY_MAX) {
                Ok(text) => text,
                Err(error)
                    if ancestor.as_os_str().is_empty() && error.kind() == ErrorKind::NotFound =>
                {
                    continue;
                }
                Err(error) => return Err(CgroupError::io(&ancestor.join(MEMORY_MAX))(error)),
            };
            if text.trim() != "max" {
                let limit = text
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| CgroupError::Malformed {
                        what: MEMORY_MAX,
                        content: text,
                    })?;
                effective = effective.min(limit);
            }
        }
        Ok(effective)
    }

    /// Publishes and creates the action's scope, then applies `requested` to it. The
    /// calling process stays where it is: the sandbox's first process joins the scope through the
    /// launcher, so the kernel killing the scope never ends the caller.
    pub(crate) fn enter(
        &self,
        requested: &ActionLimits,
        pool: &Path,
        publish: impl FnOnce(&Path) -> io::Result<()>,
    ) -> Result<CgroupScope, CgroupError> {
        let (actions, _) = self.pool(pool)?;
        let creator = self.current_creator()?;
        let cgroup = actions.join(parse::scope_name(creator, self.next_serial()));
        if self.fs.has_file(&cgroup, KILL) {
            return Err(CgroupError::io(&cgroup)(ErrorKind::AlreadyExists.into()));
        }
        let memory_cgroup = self.fs.absolute(&cgroup);
        publish(&memory_cgroup).map_err(CgroupError::io(&memory_cgroup))?;
        self.fs.create(&cgroup).map_err(CgroupError::io(&cgroup))?;

        let limits = KernelLimits::new(&self.config, requested);
        self.apply(&cgroup, &limits)?;
        let launcher: Box<[OsString]> = [
            self.join.clone().into_os_string(),
            memory_cgroup.clone().into_os_string(),
        ]
        .into();
        Ok(CgroupScope {
            cgroup,
            launcher,
            memory_cgroup,
        })
    }

    /// Reads usage without modifying the engine-owned scope.
    pub(crate) fn leave(&self, scope: &CgroupScope) -> Result<ActionUsage, CgroupError> {
        self.usage(&scope.cgroup)
    }

    pub(crate) async fn reap_worker(&self, worker: u32, pool: &Path) -> Result<(), CgroupError> {
        let (cgroup, owner) = self.pool(pool)?;
        if owner.pid != worker || self.fs.process_start(worker) == Some(owner.start) {
            return Err(CgroupError::ForeignPool {
                pool: pool.to_owned(),
            });
        }
        self.dispose(&cgroup).await
    }

    fn pool(&self, pool: &Path) -> Result<(PathBuf, parse::Creator), CgroupError> {
        let own = self.own_cgroup()?;
        let subtree = worker_subtree(&own).ok_or_else(|| CgroupError::NotPrepared {
            cgroup: own.clone(),
        })?;
        delegated(subtree)?;
        let owner = pool_owner(pool).ok_or_else(|| CgroupError::ForeignPool {
            pool: pool.to_owned(),
        })?;
        let relative = subtree.join(ACTION_CGROUP_ROOT).join(pool_name(owner));
        if self.fs.absolute(&relative) != pool {
            return Err(CgroupError::ForeignPool {
                pool: pool.to_owned(),
            });
        }
        Ok((relative, owner))
    }

    fn current_creator(&self) -> Result<parse::Creator, CgroupError> {
        let pid = std::process::id();
        let start = self
            .fs
            .process_start(pid)
            .ok_or(CgroupError::ProcessStart { pid })?;
        Ok(parse::Creator { pid, start })
    }

    fn own_cgroup(&self) -> Result<PathBuf, CgroupError> {
        self.fs
            .own_cgroup()
            .map_err(CgroupError::io(Path::new(MEMBERSHIP_FILE)))
    }

    fn next_serial(&self) -> u64 {
        self.serial.fetch_add(1, Ordering::Relaxed)
    }

    fn require_controllers(&self, subtree: &Path) -> Result<(), CgroupError> {
        let available = self.read(subtree, CONTROLLERS)?;
        match REQUIRED_CONTROLLERS
            .into_iter()
            .find(|required| !available.split_whitespace().any(|name| name == *required))
        {
            Some(controller) => Err(CgroupError::MissingController {
                cgroup: subtree.to_owned(),
                controller,
            }),
            None => Ok(()),
        }
    }

    fn apply(&self, cgroup: &Path, limits: &KernelLimits) -> Result<(), CgroupError> {
        self.write(cgroup, MEMORY_OOM_GROUP, "1")?;
        if let Some(cpu) = limits.cpu {
            self.write(cgroup, CPU_MAX, &cpu.to_string())?;
        }
        if let Some(weight) = limits.cpu_weight {
            self.write(cgroup, CPU_WEIGHT, &weight.get().to_string())?;
        }
        self.write(cgroup, PIDS_MAX, &limits.pids.to_string())
    }

    fn usage(&self, cgroup: &Path) -> Result<ActionUsage, CgroupError> {
        Ok(ActionUsage {
            peak_memory: match self.fs.read(cgroup, MEMORY_PEAK) {
                Ok(text) => Some(parse::peak_memory(&text)?),
                Err(error) if error.kind() == ErrorKind::NotFound => None,
                Err(error) => return Err(CgroupError::io(&cgroup.join(MEMORY_PEAK))(error)),
            },
            cpu_time: parse::cpu_time(&self.read(cgroup, CPU_STAT)?)?,
            oom_kills: match self.fs.read(cgroup, MEMORY_EVENTS) {
                Ok(text) => parse::oom_kills(&text)?,
                Err(error) if error.kind() == ErrorKind::NotFound => 0,
                Err(error) => return Err(CgroupError::io(&cgroup.join(MEMORY_EVENTS))(error)),
            },
        })
    }

    /// Kills every process in `cgroup`, waits until none is left, and removes it with its
    /// descendants. A cgroup that is already gone, for example removed by a racing reaper, counts
    /// as removed.
    async fn dispose(&self, cgroup: &Path) -> Result<(), CgroupError> {
        let timeout = self.config.removal_timeout;
        if self.retire(cgroup, timeout).await? {
            Ok(())
        } else {
            Err(CgroupError::StillPopulated {
                cgroup: cgroup.to_owned(),
                timeout,
            })
        }
    }

    async fn retire(&self, cgroup: &Path, timeout: Duration) -> Result<bool, CgroupError> {
        let deadline = self.clock.monotonic() + timeout;
        loop {
            self.kill(cgroup)?;
            if self.try_remove_empty(cgroup)? {
                return Ok(true);
            }
            let remaining = deadline.saturating_duration_since(self.clock.monotonic());
            if remaining.is_zero() {
                return Ok(false);
            }
            self.clock
                .sleep(remaining.min(self.config.removal_poll_interval.get()))
                .await;
        }
    }

    fn try_remove_empty(&self, cgroup: &Path) -> Result<bool, CgroupError> {
        if !self.is_empty(cgroup)? {
            return Ok(false);
        }
        match self.remove_tree(cgroup) {
            Ok(()) => Ok(true),
            Err(CgroupError::Io { source, .. }) if source.kind() == ErrorKind::ResourceBusy => {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// Kills every process in `cgroup`. A cgroup that is already gone has none left.
    fn kill(&self, cgroup: &Path) -> Result<(), CgroupError> {
        match self.fs.write(cgroup, KILL, "1") {
            Ok(()) => {
                if let Err(error) = self.boost(cgroup) {
                    tracing::warn!(cgroup = %cgroup.display(), %error, "cannot boost killed cgroup CPU weight");
                }
                Ok(())
            }
            Err(error) if error.kind() == ErrorKind::NotFound && !self.is_empty(cgroup)? => {
                Err(CgroupError::MissingKernelFeature { file: KILL })
            }
            Err(error) if error.kind() != ErrorKind::NotFound => {
                Err(CgroupError::io(&cgroup.join(KILL))(error))
            }
            _ => Ok(()),
        }
    }

    fn boost(&self, cgroup: &Path) -> Result<(), CgroupError> {
        let text = match self.fs.read(cgroup, CPU_WEIGHT) {
            Ok(text) => text,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(CgroupError::io(&cgroup.join(CPU_WEIGHT))(error)),
        };
        let weight: CpuWeight = text.trim().parse().map_err(|_| CgroupError::Malformed {
            what: CPU_WEIGHT,
            content: text,
        })?;
        if weight < CpuWeight::GATE {
            self.write(cgroup, CPU_WEIGHT, &CpuWeight::GATE.to_string())?;
        }
        Ok(())
    }

    /// Whether `cgroup` has no process left. A cgroup that is already gone is empty.
    fn is_empty(&self, cgroup: &Path) -> Result<bool, CgroupError> {
        let events = match self.fs.read(cgroup, EVENTS) {
            Ok(events) => events,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(true),
            Err(error) => return Err(CgroupError::io(&cgroup.join(EVENTS))(error)),
        };
        Ok(!parse::populated(&events)?)
    }

    /// Removes `cgroup` and its descendants, deepest first. A cgroup that is already gone is
    /// not an error.
    fn remove_tree(&self, cgroup: &Path) -> Result<(), CgroupError> {
        let mut order = Vec::new();
        self.descendants_first(cgroup, &mut order)?;
        for scope in order {
            if let Err(error) = self.fs.remove(&scope)
                && error.kind() != ErrorKind::NotFound
            {
                return Err(CgroupError::io(&scope)(error));
            }
        }
        Ok(())
    }

    fn descendants_first(
        &self,
        cgroup: &Path,
        order: &mut Vec<PathBuf>,
    ) -> Result<(), CgroupError> {
        let children = match self.fs.children(cgroup) {
            Ok(children) => children,
            Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(CgroupError::io(cgroup)(error)),
        };
        for child in children {
            self.descendants_first(&child, order)?;
        }
        order.push(cgroup.to_owned());
        Ok(())
    }

    fn create_if_missing(&self, cgroup: &Path) -> Result<(), CgroupError> {
        match self.fs.create(cgroup) {
            Err(error) if error.kind() != ErrorKind::AlreadyExists => {
                Err(CgroupError::io(cgroup)(error))
            }
            _ => Ok(()),
        }
    }

    fn move_here(&self, cgroup: &Path) -> Result<(), CgroupError> {
        self.write(cgroup, PROCS, &std::process::id().to_string())
    }

    fn children(&self, cgroup: &Path) -> Result<Vec<PathBuf>, CgroupError> {
        self.fs.children(cgroup).map_err(CgroupError::io(cgroup))
    }

    fn read(&self, cgroup: &Path, file: &str) -> Result<String, CgroupError> {
        self.fs
            .read(cgroup, file)
            .map_err(CgroupError::io(&cgroup.join(file)))
    }

    fn write(&self, cgroup: &Path, file: &str, value: &str) -> Result<(), CgroupError> {
        self.fs
            .write(cgroup, file, value)
            .map_err(CgroupError::io(&cgroup.join(file)))
    }
}

fn pool_name(owner: parse::Creator) -> String {
    format!("{ACTION_POOL_PREFIX}{}", parse::scope_name(owner, 0))
}

fn pool_owner(pool: &Path) -> Option<parse::Creator> {
    let name = pool
        .file_name()?
        .to_str()?
        .strip_prefix(ACTION_POOL_PREFIX)?;
    let owner = parse::scope_creator(Path::new(name))?;
    (pool.file_name()? == OsStr::new(&pool_name(owner))).then_some(owner)
}

/// The subtree above `cgroup` when `cgroup` is the worker's leaf.
fn worker_subtree(cgroup: &Path) -> Option<&Path> {
    if cgroup.file_name() == Some(OsStr::new(WORKER_LEAF)) {
        cgroup.parent()
    } else {
        None
    }
}

/// A subtree must be below the root cgroup, which has no delegation.
fn delegated(subtree: &Path) -> Result<(), CgroupError> {
    if subtree.as_os_str().is_empty() {
        Err(CgroupError::NoDelegatedSubtree)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{ENABLE_CONTROLLERS, REQUIRED_CONTROLLERS};

    #[test]
    fn enabled_controllers_match_required_controllers() {
        assert_eq!(
            ENABLE_CONTROLLERS,
            REQUIRED_CONTROLLERS
                .map(|name| format!("+{name}"))
                .join(" ")
        );
    }
}
