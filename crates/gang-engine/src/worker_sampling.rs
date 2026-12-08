//! Periodic resource sampling and worker-wide pressure enforcement (`§5.8` & `§6.4`).
//!
//! Tracks active execution attempts, samples per-attempt `cgroup` v2 memory/`CPU`/`OOM` counters
//! and scratch-directory disk usage, polls worker-wide memory `PSI` and `statvfs` free space
//! (incorporating bounded graveyard `reclaimable_bytes` credit and the 2% emergency floor), and
//! drives [`MemoryPressureMonitor`], [`DiskPressureMonitor`], [`SoftCeilingMonitor`],
//! [`QuiescenceGate`], and [`pick_pressure_victim`] to terminate victims cleanly.

#[cfg(any(target_os = "linux", test))]
use std::collections::HashMap;
#[cfg(any(target_os = "linux", test))]
use std::collections::HashSet;
use std::collections::VecDeque;
use std::ffi::OsStr;
use std::future::Future;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use gang_clock::{Clock, Tick};
use gang_config::CpuTuning;
use gang_config::DiskEnforcement;
use gang_config::DiskTuning;
use gang_config::MemoryEnforcement;
use gang_config::MemoryTuning;
use gang_os::cgroup::smallest_memory_limit;
use gang_reapi::leadingterm::gang::worker::v1 as proto;
use gang_scheduler::CpuHist;
use gang_scheduler::DiskPressureMonitor;
use gang_scheduler::DiskSample;
use gang_scheduler::MemoryPressureMonitor;
use gang_scheduler::PressureCandidate;
use gang_scheduler::PriorityTier;
use gang_scheduler::QuiescenceGate;
use gang_scheduler::SoftCeilingMonitor;
use gang_scheduler::SoftVerdict;
use gang_scheduler::parse_psi_total_us;
use gang_scheduler::pick_pressure_victim;
use gang_scheduler::reclaimable_bytes;
use gang_scheduler::soft_ceiling;
use gang_types::AttemptId;
use gang_types::Percent;
use parking_lot::Mutex;
use tokio::sync::Notify;

/// Filename written by `gang exec` inside `.side_channels/<attempt_id>/` carrying the absolute
/// action `cgroup` path.
pub(crate) const REPORT_CGROUP_FILE: &str = "report.cgroup";

/// `cgroup` v2 file reporting current memory usage in bytes.
const MEMORY_CURRENT_FILE: &str = "memory.current";
/// `cgroup` v2 file reporting peak memory usage in bytes.
const MEMORY_PEAK_FILE: &str = "memory.peak";
const MEMORY_STAT_FILE: &str = "memory.stat";
/// `cgroup` v2 file reporting memory `PSI` stall counters.
const MEMORY_PRESSURE_FILE: &str = "memory.pressure";
/// `cgroup` v2 file reporting hierarchical memory events (`oom_kill`).
const MEMORY_EVENTS_FILE: &str = "memory.events";
/// `cgroup` v2 file reporting `CPU` time counters (`usage_usec`).
const CPU_STAT_FILE: &str = "cpu.stat";
const CPU_PRESSURE_FILE: &str = "cpu.pressure";

/// Measured resource usage accumulated for one execution attempt.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttemptUsage {
    /// Cumulative `CPU` time consumed by the attempt, when measured.
    pub cpu_time: Option<Duration>,
    /// Cumulative CPU pressure stall time (`cpu.pressure` `some` total), when measured.
    /// `None` when `cpu.pressure` is absent or unreadable; never fabricated as zero.
    pub cpu_pressure: Option<Duration>,
    /// The `[actions.cpu] window_quantile` quantile of the attempt's mean CPU burn in millicores
    /// over each full trailing `[actions.cpu] sustained_window`, so the load the attempt spent
    /// most of its time at rather than its peak; `None` until the attempt has run for at least
    /// one window.
    pub window_quantile_cpu_millicores: Option<u64>,
    /// Peak memory of the attempt, in bytes: its largest sampled working set (`memory.current`
    /// less inactive file cache), so reclaimable page cache is not counted. The scope's
    /// `memory.peak` or the sandbox's report stands in only when no working set was sampled. The
    /// scheduler learns this value and the action result reports the same one.
    pub peak_memory_bytes: Option<u64>,
    /// Peak action work-directory disk usage observed for the attempt, in bytes.
    pub peak_disk_bytes: Option<u64>,
    /// Hierarchical kernel `OOM` kill count observed in the attempt's `cgroup` or report.
    pub oom_kills: u64,
    /// Whether periodic resource sampling observed the running attempt.
    pub sampled: bool,
    working_set_observed: bool,
}

impl AttemptUsage {
    /// Records a fallback memory reading in bytes (the scope's `memory.peak` or the sandbox's
    /// report), retaining the maximum; ignored once a working set was sampled.
    pub fn record_memory(&mut self, bytes: u64) {
        if self.working_set_observed {
            return;
        }
        self.peak_memory_bytes = Some(self.peak_memory_bytes.map_or(bytes, |prev| prev.max(bytes)));
    }

    /// Records a sampled working set, replacing any earlier kernel peak fallback.
    pub fn record_working_set(&mut self, bytes: u64) {
        if self.working_set_observed {
            self.peak_memory_bytes =
                Some(self.peak_memory_bytes.map_or(bytes, |prev| prev.max(bytes)));
        } else {
            self.peak_memory_bytes = Some(bytes);
            self.working_set_observed = true;
        }
    }

    /// Records a disk usage observation in bytes, retaining the maximum peak.
    pub fn record_disk(&mut self, bytes: u64) {
        self.peak_disk_bytes = Some(self.peak_disk_bytes.map_or(bytes, |prev| prev.max(bytes)));
    }

    /// Records cumulative `CPU` time, retaining the maximum monotonic reading.
    pub fn record_cpu_time(&mut self, cpu_time: Duration) {
        self.cpu_time = Some(self.cpu_time.map_or(cpu_time, |prev| prev.max(cpu_time)));
    }

    /// Records cumulative CPU pressure stall time (`cpu.pressure` `some` total), retaining the
    /// maximum monotonic reading.
    pub fn record_cpu_pressure(&mut self, cpu_pressure: Duration) {
        self.cpu_pressure = Some(
            self.cpu_pressure
                .map_or(cpu_pressure, |prev| prev.max(cpu_pressure)),
        );
    }

    /// Records hierarchical `OOM` kills, retaining the maximum monotonic count.
    pub fn record_oom_kills(&mut self, oom_kills: u64) {
        self.oom_kills = self.oom_kills.max(oom_kills);
    }

    /// Converts measured usage into its `worker.v1` protobuf representation.
    #[must_use]
    pub fn to_proto(&self) -> proto::ResourceUsage {
        proto::ResourceUsage {
            cpu_time: self.cpu_time.map(duration_to_proto),
            window_quantile_cpu_millicores: self.window_quantile_cpu_millicores,
            cpu_pressure: self.cpu_pressure.map(duration_to_proto),
            peak_memory_bytes: self.peak_memory_bytes,
            peak_disk_bytes: self.peak_disk_bytes,
            oom_kills: self.oom_kills,
            sampled: self.sampled,
            ..proto::ResourceUsage::default()
        }
    }
}

/// Converts a non-negative [`Duration`] to [`prost_types::Duration`], clamping seconds at `i64::MAX`.
#[must_use]
pub(crate) fn duration_to_proto(duration: Duration) -> prost_types::Duration {
    let seconds = i64::try_from(duration.as_secs()).unwrap_or(i64::MAX);
    let nanos = i32::try_from(duration.subsec_nanos()).unwrap_or(999_999_999);
    prost_types::Duration { seconds, nanos }
}

/// Shared state behind a [`KillTrigger`]/[`KillWaiter`] pair.
#[derive(Debug, Default)]
struct KillChannelInner {
    reason: Mutex<Option<proto::KillReason>>,
    notify: Notify,
}

/// Handle used to request termination of one running attempt.
///
/// Cloning shares the same first-writer-wins kill latch so both controller `Kill` frames and
/// worker pressure/soft-ceiling monitors can race cleanly without double-killing.
#[derive(Debug, Clone)]
pub struct KillTrigger {
    inner: Arc<KillChannelInner>,
}

impl KillTrigger {
    /// Signals that the attempt must be terminated for `reason`.
    ///
    /// Returns `true` if this call was the first to trigger termination, or `false` if a kill
    /// reason was already recorded.
    #[must_use]
    pub fn kill(&self, reason: proto::KillReason) -> bool {
        let won = {
            let mut slot = self.inner.reason.lock();
            if slot.is_some() {
                false
            } else {
                *slot = Some(reason);
                true
            }
        };
        if won {
            self.inner.notify.notify_waiters();
        }
        won
    }

    /// Returns whether termination has already been triggered.
    #[must_use]
    pub fn is_killed(&self) -> bool {
        self.inner.reason.lock().is_some()
    }

    /// Returns the recorded kill reason, if triggered.
    #[must_use]
    pub fn reason(&self) -> Option<proto::KillReason> {
        *self.inner.reason.lock()
    }
}

/// Receiver awaited by the attempt runner for external or pressure-triggered kills.
#[derive(Debug, Clone)]
pub struct KillWaiter {
    inner: Arc<KillChannelInner>,
}

impl KillWaiter {
    /// Waits until a [`KillTrigger::kill`] call fires and returns the winning [`proto::KillReason`].
    ///
    /// Cancellation-safe and never resolves spuriously if trigger clones are dropped without killing.
    pub async fn wait(&self) -> proto::KillReason {
        loop {
            let notified = self.inner.notify.notified();
            if let Some(reason) = *self.inner.reason.lock() {
                return reason;
            }
            notified.await;
        }
    }

    /// Returns the recorded kill reason immediately if already triggered.
    #[must_use]
    pub fn reason(&self) -> Option<proto::KillReason> {
        *self.inner.reason.lock()
    }
}

/// Creates a paired [`KillTrigger`] and [`KillWaiter`] for one execution attempt.
#[must_use]
pub fn kill_channel() -> (KillTrigger, KillWaiter) {
    let inner = Arc::new(KillChannelInner::default());
    (
        KillTrigger {
            inner: Arc::clone(&inner),
        },
        KillWaiter { inner },
    )
}

/// Tracks total reclaimable bytes currently queued or deleting in `.graveyard` (`§6.5`).
#[derive(Debug, Default)]
pub struct GraveyardPending {
    bytes: AtomicU64,
}

impl GraveyardPending {
    /// Creates an empty graveyard byte counter.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            bytes: AtomicU64::new(0),
        }
    }

    /// Records a newly enqueued graveyard entry using [`reclaimable_bytes`] and returns the
    /// reclaimable byte count to pass back to [`Self::complete`] when deletion finishes or fails.
    #[must_use]
    pub fn enqueue(&self, walk_bytes: u64, cas_shared_bytes: u64) -> u64 {
        let reclaimable = reclaimable_bytes(walk_bytes, cas_shared_bytes);
        let _ = self
            .bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_add(reclaimable))
            });
        reclaimable
    }

    /// Decrements pending reclaimable bytes once a graveyard entry finishes or fails.
    pub fn complete(&self, reclaimable: u64) {
        let _ = self
            .bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_sub(reclaimable))
            });
    }

    /// Returns the current sum of reclaimable bytes awaiting deletion in `.graveyard`.
    #[must_use]
    pub fn pending_bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }
}

/// One point-in-time `cgroup` v2 reading for a single running attempt.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttemptCgroupSample {
    /// Current memory usage from `memory.current`, in bytes.
    pub current_memory_bytes: Option<u64>,
    /// Current working set, excluding inactive file cache where available.
    pub working_set_memory_bytes: Option<u64>,
    /// Peak memory usage from `memory.peak`, in bytes.
    pub peak_memory_bytes: Option<u64>,
    /// Cumulative `CPU` time from `cpu.stat` (`usage_usec`).
    pub cpu_time: Option<Duration>,
    /// Cumulative CPU stall time from the attempt's CPU pressure counter.
    pub cpu_psi_total_usec: Option<u64>,
    /// Hierarchical `OOM` kills from `memory.events` (`oom_kill`).
    pub oom_kills: u64,
}

impl AttemptCgroupSample {
    /// Returns `true` when at least one `cgroup` counter was read.
    #[must_use]
    pub const fn observed(&self) -> bool {
        self.current_memory_bytes.is_some()
            || self.working_set_memory_bytes.is_some()
            || self.peak_memory_bytes.is_some()
            || self.cpu_time.is_some()
            || self.cpu_psi_total_usec.is_some()
            || self.oom_kills > 0
    }
}

/// One point-in-time reading of the worker-wide action memory pool `cgroup`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemoryPoolSample {
    /// Cumulative `PSI` stall time in microseconds from `memory.pressure`.
    pub psi_total_us: Option<u64>,
    /// Available bytes remaining in the pool (`min(memory.max, memory.high) - memory.current`).
    pub available_bytes: Option<u64>,
}

/// Cumulative CPU use and pressure counters from the action pool.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CpuPoolSample {
    /// Cumulative CPU use in microseconds.
    pub usage_usec: Option<u64>,
    /// Cumulative CPU pressure stalls in microseconds.
    pub psi_total_usec: Option<u64>,
}

/// Abstraction over OS/filesystem probes for sampling and pressure monitors.
///
/// Production workers use [`SystemProbe`]; tests inject deterministic synthetic probes without
/// touching `/sys/fs/cgroup` or host disk volumes.
pub trait SampleProbe: Send + Sync {
    /// Reads the validated absolute action `cgroup` path from `<side_channel_dir>/report.cgroup`.
    fn read_attempt_cgroup_path(&self, side_channel_dir: &Path) -> Option<PathBuf>;

    /// Reads per-attempt `cgroup` counters (`memory.current`, `memory.peak`, `cpu.stat`,
    /// `memory.events`).
    fn read_attempt_cgroup(&self, cgroup: &Path) -> AttemptCgroupSample;

    /// Measures allocated bytes currently held in `<work>/<attempt_id>`.
    fn read_attempt_disk(&self, attempt_dir: &Path) -> Option<u64>;

    /// Reads resident memory bytes across the attempt's process group when no `cgroup` is reported.
    fn read_attempt_process_group_memory(&self, _pgid: u32) -> Option<u64> {
        None
    }

    /// Measures an action tree rooted at the trusted sandbox PID, when available.
    fn read_attempt_tree_memory(&self, wrapper: u32, _sandbox: Option<u32>) -> Option<u64> {
        self.read_attempt_process_group_memory(wrapper)
    }

    /// Reads worker-wide memory `PSI` and pool availability from the action memory pool `cgroup`.
    fn read_memory_pool(&self, pool_cgroup: &Path) -> MemoryPoolSample;

    /// Reads cumulative CPU use and pressure for the action pool.
    fn read_cpu_pool(&self, _pool_cgroup: Option<&Path>) -> CpuPoolSample {
        CpuPoolSample::default()
    }

    /// Queries `statvfs` free/total space on `work_dir` alongside current graveyard pending bytes.
    fn read_disk_space(&self, work_dir: &Path) -> Option<DiskSample>;
}

/// Production [`SampleProbe`] reading `cgroup` v2 files, `gang_os::fs::usage`, `gang_os::fs::space`,
/// and [`GraveyardPending`].
#[derive(Debug, Clone)]
pub struct SystemProbe {
    graveyard: Arc<GraveyardPending>,
}

impl SystemProbe {
    /// Creates a [`SystemProbe`] incorporating `graveyard` pending bytes into disk samples.
    #[must_use]
    pub const fn new(graveyard: Arc<GraveyardPending>) -> Self {
        Self { graveyard }
    }

    /// Returns the shared [`GraveyardPending`] counter.
    #[must_use]
    pub fn graveyard(&self) -> &Arc<GraveyardPending> {
        &self.graveyard
    }
}

impl SampleProbe for SystemProbe {
    fn read_attempt_cgroup_path(&self, side_channel_dir: &Path) -> Option<PathBuf> {
        read_cgroup_side_channel(side_channel_dir)
    }

    fn read_attempt_cgroup(&self, cgroup: &Path) -> AttemptCgroupSample {
        read_cgroup_sample(cgroup)
    }

    fn read_attempt_disk(&self, attempt_dir: &Path) -> Option<u64> {
        read_attempt_disk(attempt_dir)
    }

    fn read_attempt_process_group_memory(&self, pgid: u32) -> Option<u64> {
        read_process_tree_bytes(pgid, None)
    }

    fn read_attempt_tree_memory(&self, wrapper: u32, sandbox: Option<u32>) -> Option<u64> {
        read_process_tree_bytes(wrapper, sandbox)
    }

    fn read_memory_pool(&self, pool_cgroup: &Path) -> MemoryPoolSample {
        read_memory_pool_sample(pool_cgroup)
    }

    fn read_cpu_pool(&self, pool_cgroup: Option<&Path>) -> CpuPoolSample {
        let pool = pool_cgroup.unwrap_or_else(|| Path::new("/sys/fs/cgroup"));
        let usage_usec = gang_os::fs::read_to_string_optional(&pool.join(CPU_STAT_FILE))
            .ok()
            .flatten()
            .and_then(|text| parse_cpu_stat_usage(&text))
            .and_then(|duration| u64::try_from(duration.as_micros()).ok());
        let psi = gang_os::fs::read_to_string_optional(&pool.join(CPU_PRESSURE_FILE))
            .ok()
            .flatten()
            .and_then(|text| parse_psi_total_us(&text))
            .or_else(|| {
                gang_os::fs::read_to_string_optional(Path::new("/proc/pressure/cpu"))
                    .ok()
                    .flatten()
                    .and_then(|text| parse_psi_total_us(&text))
            });
        CpuPoolSample {
            usage_usec,
            psi_total_usec: psi,
        }
    }

    fn read_disk_space(&self, work_dir: &Path) -> Option<DiskSample> {
        let space = gang_os::fs::space(work_dir).ok()?;
        Some(DiskSample {
            free_bytes: space.available.get(),
            total_bytes: space.total.get(),
            graveyard_pending_bytes: self.graveyard.pending_bytes(),
        })
    }
}

pub(crate) fn read_attempt_disk(attempt_dir: &Path) -> Option<u64> {
    gang_os::fs::usage(attempt_dir)
        .ok()
        .map(gang_types::Bytes::get)
}

/// Parses a single decimal `u64` from a `cgroup` interface file (`memory.current`, `memory.peak`).
#[must_use]
pub fn parse_cgroup_u64(text: &str) -> Option<u64> {
    text.trim().parse::<u64>().ok()
}

/// Parses cumulative `CPU` time from the `usage_usec` line of a `cgroup` v2 `cpu.stat` file.
#[must_use]
pub fn parse_cpu_stat_usage(text: &str) -> Option<Duration> {
    text.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        match (fields.next(), fields.next()) {
            (Some("usage_usec"), Some(value)) => {
                value.parse::<u64>().ok().map(Duration::from_micros)
            }
            _ => None,
        }
    })
}

/// Parses hierarchical `oom_kill` count from a `cgroup` v2 `memory.events` file.
#[must_use]
pub fn parse_memory_events_oom_kills(text: &str) -> Option<u64> {
    text.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        match (fields.next(), fields.next()) {
            (Some("oom_kill"), Some(value)) => value.parse::<u64>().ok(),
            _ => None,
        }
    })
}

/// Reads and validates `<side_channel_dir>/report.cgroup` written by `gang exec`.
///
/// Rejects empty, non-absolute, `NUL`-containing, or `..`-traversing paths.
#[must_use]
pub fn read_cgroup_side_channel(side_channel_dir: &Path) -> Option<PathBuf> {
    let bytes = gang_os::fs::read_optional(&side_channel_dir.join(REPORT_CGROUP_FILE))
        .ok()
        .flatten()?;
    if bytes.is_empty() || bytes.contains(&0) {
        return None;
    }
    let path = PathBuf::from(OsStr::from_bytes(&bytes));
    if !path.is_absolute()
        || path
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return None;
    }
    Some(path)
}

/// Reads per-attempt `cgroup` v2 counters from `cgroup`.
#[must_use]
pub fn read_cgroup_sample(cgroup: &Path) -> AttemptCgroupSample {
    let current_memory_bytes =
        gang_os::fs::read_to_string_optional(&cgroup.join(MEMORY_CURRENT_FILE))
            .ok()
            .flatten()
            .and_then(|text| parse_cgroup_u64(&text));
    let working_set_memory_bytes =
        gang_os::fs::read_to_string_optional(&cgroup.join(MEMORY_STAT_FILE))
            .ok()
            .flatten()
            .and_then(|text| parse_working_set(&text, current_memory_bytes))
            .or(current_memory_bytes);
    let peak_memory_bytes = gang_os::fs::read_to_string_optional(&cgroup.join(MEMORY_PEAK_FILE))
        .ok()
        .flatten()
        .and_then(|text| parse_cgroup_u64(&text));
    let cpu_time = gang_os::fs::read_to_string_optional(&cgroup.join(CPU_STAT_FILE))
        .ok()
        .flatten()
        .and_then(|text| parse_cpu_stat_usage(&text));
    let cpu_psi_total_usec = gang_os::fs::read_to_string_optional(&cgroup.join(CPU_PRESSURE_FILE))
        .ok()
        .flatten()
        .and_then(|text| parse_psi_total_us(&text));
    let oom_kills = gang_os::fs::read_to_string_optional(&cgroup.join(MEMORY_EVENTS_FILE))
        .ok()
        .flatten()
        .and_then(|text| parse_memory_events_oom_kills(&text))
        .unwrap_or(0);
    AttemptCgroupSample {
        current_memory_bytes,
        working_set_memory_bytes,
        peak_memory_bytes,
        cpu_time,
        cpu_psi_total_usec,
        oom_kills,
    }
}

fn parse_working_set(text: &str, current: Option<u64>) -> Option<u64> {
    let (mut anon, mut shmem, mut active, mut inactive) = (None, None, None, None);
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let (Some(name), Some(value)) = (fields.next(), fields.next()) else {
            continue;
        };
        let Ok(value) = value.parse::<u64>() else {
            continue;
        };
        match name {
            "anon" => anon = Some(value),
            "shmem" => shmem = Some(value),
            "active_file" => active = Some(value),
            "inactive_file" => inactive = Some(value),
            _ => {}
        }
    }
    match (anon, shmem, active) {
        (Some(a), Some(s), Some(f)) => Some(a.saturating_add(s).saturating_add(f)),
        _ => current
            .zip(inactive)
            .map(|(total, cache)| total.saturating_sub(cache)),
    }
}

/// Parses the parent, group and session IDs from a Linux process stat line.
#[cfg(any(target_os = "linux", test))]
fn parse_proc_stat(stat: &str) -> Option<(u32, u32, u32)> {
    let mut fields = stat.get(stat.rfind(')')? + 1..)?.split_whitespace();
    fields.next()?;
    Some((
        fields.next()?.parse().ok()?,
        fields.next()?.parse().ok()?,
        fields.next()?.parse().ok()?,
    ))
}

#[cfg(any(target_os = "linux", test))]
fn parse_memory_kib(text: &str, field: &str) -> Option<u64> {
    text.lines().find_map(|line| {
        let rest = line.strip_prefix(field)?;
        let kib = rest.split_whitespace().next()?.parse::<u64>().ok()?;
        Some(kib.saturating_mul(1024))
    })
}

#[cfg(any(target_os = "linux", test))]
fn collect_process_tree_pids(
    processes: impl IntoIterator<Item = (u32, u32, u32, u32)>,
    root: u32,
    include_session: bool,
) -> HashSet<u32> {
    let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
    let mut selected = HashSet::new();
    for (pid, parent, group, session) in processes {
        children.entry(parent).or_default().push(pid);
        if pid == root || group == root || (include_session && session == root) {
            selected.insert(pid);
        }
    }
    let mut queue: VecDeque<u32> = selected.iter().copied().collect();
    while let Some(pid) = queue.pop_front() {
        if let Some(descendants) = children.get(&pid) {
            for child in descendants {
                if selected.insert(*child) {
                    queue.push_back(*child);
                }
            }
        }
    }
    selected
}

#[cfg(target_os = "linux")]
fn read_process_tree_bytes(wrapper: u32, sandbox: Option<u32>) -> Option<u64> {
    read_process_tree_pss_from(Path::new("/proc"), wrapper, sandbox)
}

#[cfg(target_os = "linux")]
fn read_process_tree_pss_from(proc_root: &Path, wrapper: u32, sandbox: Option<u32>) -> Option<u64> {
    let mut processes = Vec::new();
    for entry in std::fs::read_dir(proc_root).ok()?.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        let Some((parent, group, session)) = parse_proc_stat(&stat) else {
            continue;
        };
        processes.push((pid, parent, group, session));
    }
    let mut selected = collect_process_tree_pids(
        processes.iter().copied(),
        sandbox.unwrap_or(wrapper),
        sandbox.is_some(),
    );
    if selected.is_empty() && sandbox.is_some() {
        selected = collect_process_tree_pids(processes, wrapper, false);
    }
    let mut total = 0_u64;
    let mut matched = false;
    for pid in selected {
        let path = proc_root.join(pid.to_string()).join("smaps_rollup");
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return None,
        };
        let bytes = parse_memory_kib(&text, "Pss:")?;
        total = total.saturating_add(bytes);
        matched = true;
    }
    matched.then_some(total)
}

#[cfg(not(target_os = "linux"))]
const fn read_process_tree_bytes(_wrapper: u32, _sandbox: Option<u32>) -> Option<u64> {
    None
}

/// Reads worker-wide action memory pool `PSI` and available bytes from `pool_cgroup`.
#[must_use]
pub fn read_memory_pool_sample(pool_cgroup: &Path) -> MemoryPoolSample {
    let psi_total_us =
        gang_os::fs::read_to_string_optional(&pool_cgroup.join(MEMORY_PRESSURE_FILE))
            .ok()
            .flatten()
            .and_then(|text| parse_psi_total_us(&text));
    let current = gang_os::fs::read_to_string_optional(&pool_cgroup.join(MEMORY_CURRENT_FILE))
        .ok()
        .flatten()
        .and_then(|text| parse_cgroup_u64(&text));
    let limit = smallest_memory_limit([pool_cgroup], |level, file| {
        gang_os::fs::read_to_string_optional(&level.join(file)).map_err(|error| error.source)
    });
    let available_bytes = match (current, limit) {
        (Some(current), Ok(Some(limit))) => Some(limit.saturating_sub(current)),
        _ => None,
    };
    MemoryPoolSample {
        psi_total_us,
        available_bytes,
    }
}

/// Configuration for [`WorkerSampler`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SamplingConfig {
    /// CPU sampling and reclamation policy.
    pub cpu: CpuTuning,
    /// Physical instance CPU capacity in millicores.
    pub physical_cpu_millicores: u64,
    /// Memory sampling, pressure, and soft-ceiling policy.
    pub memory: MemoryTuning,
    /// Disk sampling, pressure, and soft-ceiling policy.
    pub disk: DiskTuning,
    /// Absolute path to the worker's action memory pool `cgroup`, when limits are active.
    pub memory_pool: Option<PathBuf>,
    /// Worker scratch directory monitored by `statvfs`.
    pub work_directory: PathBuf,
    /// Instance scratch disk capacity used to cap graveyard credit at 10%.
    pub disk_per_instance_bytes: u64,
}

/// Registration payload for one running attempt tracked by [`SamplingRegistry`].
#[derive(Debug, Clone)]
pub struct AttemptRegistration {
    /// Attempt identifier.
    pub attempt: AttemptId,
    /// Path to `<work>/<attempt_id>`.
    pub attempt_dir: PathBuf,
    /// Path to `<work>/.side_channels/<attempt_id>`.
    pub side_channel_dir: PathBuf,
    /// Memory reservation in bytes (`0` when unreserved).
    pub reserved_memory_bytes: u64,
    /// Initial reserved CPU in millicores.
    pub reserved_cpu_millicores: u64,
    /// Whether the scheduler protects this CPU reservation from reclamation.
    pub guaranteed: bool,
    /// REAPI priority at dispatch; unknown work is never considered reclaimable by tier.
    pub priority: Option<i32>,
    /// Disk reservation in bytes (`0` when unreserved).
    pub reserved_disk_bytes: u64,
    /// Kill handle used by pressure and soft-ceiling monitors to terminate this attempt.
    pub kill: KillTrigger,
}

/// Per-attempt state maintained inside [`SamplingRegistry`].
#[derive(Debug)]
struct TrackedAttempt {
    attempt: AttemptId,
    attempt_dir: PathBuf,
    side_channel_dir: PathBuf,
    cgroup: Option<PathBuf>,
    pgid: Option<u32>,
    accounting_pid: Option<u32>,
    reserved_memory_bytes: u64,
    reserved_cpu_millicores: u64,
    guaranteed: bool,
    tier: PriorityTier,
    cpu_psi_previous: Option<(Tick, u64)>,
    cpu_psi_percent: Option<u32>,
    last_reported_cpu_millicores: u64,
    last_reported_memory_bytes: u64,
    last_working_set_bytes: u64,
    cpu_previous: Option<(Tick, Duration)>,
    cpu_interval: Option<(Tick, Tick, u64)>,
    cpu_window: CpuWindow,
    observed_cpu_millicores: u64,
    reserved_disk_bytes: u64,
    /// Working set from the latest sample, falling back to `memory.current` only when none was
    /// sampled. Ranks pressure victims and feeds the soft ceiling, on the same basis as the
    /// reservation learned from working sets.
    last_memory_bytes: u64,
    last_disk_bytes: u64,
    usage: AttemptUsage,
    memory_soft: Option<SoftCeilingMonitor>,
    disk_soft: Option<SoftCeilingMonitor>,
    killing: bool,
    kill: KillTrigger,
}

impl TrackedAttempt {
    /// The usage measured so far, with the window quantile read from the window means.
    fn usage_snapshot(&self, quantile: Percent) -> AttemptUsage {
        AttemptUsage {
            window_quantile_cpu_millicores: self.cpu_window.quantile(quantile),
            ..self.usage
        }
    }
}

/// Bounded trailing window of cumulative `CPU` readings for one attempt, and the distribution of
/// the mean burn over every full window so far.
///
/// Holds the newest reading and the latest one at or before `window` ago, so the mean burn over
/// the trailing window is available without per-sample allocation. Each sample interval that
/// ends a full window adds that mean to a fixed [`CpuHist`], so the histogram weighs every
/// window by the time the attempt spent at that load.
#[derive(Debug)]
pub(crate) struct CpuWindow {
    window: Duration,
    samples: VecDeque<(Tick, Duration)>,
    means: CpuHist,
    peak_mean: u64,
}

impl CpuWindow {
    pub(crate) fn new(window: Duration, sample_interval: Duration) -> Self {
        let intervals = window
            .as_nanos()
            .div_ceil(sample_interval.as_nanos().max(1));
        let capacity = usize::try_from(intervals).unwrap_or(usize::MAX - 2) + 2;
        Self {
            window,
            samples: VecDeque::with_capacity(capacity),
            means: CpuHist::default(),
            peak_mean: 0,
        }
    }

    /// Records a cumulative reading and, once the readings span a full window, folds the mean
    /// burn in millicores over the trailing window into the distribution.
    pub(crate) fn record(&mut self, now: Tick, cpu: Duration) {
        if self.samples.len() == self.samples.capacity() {
            self.samples.pop_front();
        }
        self.samples.push_back((now, cpu));
        while self.samples.len() >= 2
            && now.saturating_duration_since(self.samples[1].0) >= self.window
        {
            self.samples.pop_front();
        }
        let Some(&(start, base)) = self.samples.front() else {
            return;
        };
        let elapsed = now.saturating_duration_since(start).as_micros();
        if elapsed < self.window.as_micros() {
            return;
        }
        let Some(consumed) = cpu.checked_sub(base) else {
            return;
        };
        let mean =
            u64::try_from(consumed.as_micros().saturating_mul(1_000) / elapsed).unwrap_or(u64::MAX);
        self.means.add(mean, 1);
        self.peak_mean = self.peak_mean.max(mean);
    }

    /// The `quantile` of the window means recorded so far, never above the largest of them, or
    /// `None` while no full window has elapsed.
    pub(crate) fn quantile(&self, quantile: Percent) -> Option<u64> {
        (self.means.total() > 0).then(|| {
            self.means
                .percentile_midpoint_with(&CpuHist::default(), quantile)
                .min(self.peak_mean)
        })
    }

    /// Like [`Self::quantile`], but `None` until the attempt has enough windows for the quantile
    /// to exclude at least one of them: `ceil(100 / (100 - quantile))`, so 20 at 95. Before
    /// that the nearest-rank quantile is the maximum, which is the peak this statistic replaces.
    /// A quantile of 100 can never exclude a window.
    fn settled_quantile(&self, quantile: Percent) -> Option<u64> {
        let excluded = 100_u64.checked_sub(u64::from(quantile.get()))?;
        let needed = 100_u64.checked_div(excluded)? + u64::from(100 % excluded != 0);
        (self.means.total() >= needed).then(|| self.quantile(quantile))?
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.samples.len()
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.samples.capacity()
    }
}

#[derive(Clone, Copy, Default)]
struct TierUsage {
    observed: u64,
    guaranteed: u64,
    elastic: u64,
    psi: Option<u32>,
    discountable: u64,
    undiscounted_psi: Option<u32>,
}

impl TierUsage {
    fn merge(self, other: Self) -> Self {
        Self {
            observed: self.observed.saturating_add(other.observed),
            guaranteed: self.guaranteed.saturating_add(other.guaranteed),
            elastic: self.elastic.saturating_add(other.elastic),
            psi: self.psi.max(other.psi),
            discountable: self.discountable.saturating_add(other.discountable),
            undiscounted_psi: self.undiscounted_psi.max(other.undiscounted_psi),
        }
    }
}

fn cpu_saturated(cpu: &CpuTuning, physical: u64, usage: u64, psi: u32, latched: bool) -> bool {
    let cpu_percent = u128::from(usage) * 100;
    if latched {
        !(cpu_percent <= u128::from(physical) * u128::from(cpu.clear_utilization_percent.get())
            && psi <= u32::from(cpu.clear_psi_percent.get()))
    } else {
        cpu_percent >= u128::from(physical) * u128::from(cpu.saturate_utilization_percent.get())
            || psi >= u32::from(cpu.saturate_psi_percent.get())
    }
}

fn cpu_psi_percent(delta: u64, elapsed_micros: u128) -> u32 {
    u32::try_from(
        (u128::from(delta) * 100)
            .checked_div(elapsed_micros)
            .unwrap_or(0)
            .min(100),
    )
    .unwrap_or(100)
}

/// Shared mutable state for active attempts and the post-kill quiescence gate.
#[derive(Debug)]
struct RegistryState {
    cpu_policy: CpuTuning,
    memory_policy: MemoryTuning,
    disk_policy: DiskTuning,
    attempts: Vec<TrackedAttempt>,
    quiescence: QuiescenceGate<AttemptId>,
    load: Option<proto::WorkerLoad>,
    last_admitted_assign_seq: u64,
    session_generation: u64,
}

/// Thread-safe handle connecting [`WorkerSampler`] with running attempt executions.
#[derive(Debug, Clone)]
pub struct SamplingRegistry {
    state: Arc<Mutex<RegistryState>>,
}

impl SamplingRegistry {
    /// Starts a new worker session and invalidates prior telemetry.
    pub fn start_session(&self) {
        let mut state = self.state.lock();
        state.session_generation = state.session_generation.saturating_add(1);
        state.last_admitted_assign_seq = 0;
        state.load = None;
    }

    /// Marks an assignment admitted before subsequent CPU sampling intervals.
    pub fn admit_assignment(&self, assign_seq: u64) {
        let mut state = self.state.lock();
        state.last_admitted_assign_seq = state.last_admitted_assign_seq.max(assign_seq);
    }

    /// Returns the latest measured worker CPU load, if two samples were observed.
    #[must_use]
    pub fn cpu_load(&self) -> Option<proto::WorkerLoad> {
        self.state.lock().load
    }

    pub(crate) fn cpu_is_saturated(&self, priority: Option<i32>) -> bool {
        self.cpu_load().is_some_and(|load| {
            let tier = priority.map(PriorityTier::from_priority);
            match tier {
                Some(PriorityTier::Gate) => load.gate_cpu,
                Some(PriorityTier::Interactive) => load.interactive_cpu,
                _ => None,
            }
            .map_or(load.cpu_saturated, |tier_load| tier_load.saturated)
        })
    }

    /// Returns the live usage that changed materially since the last report: the attempt's
    /// current CPU estimate, up or down, once it has enough windows to be a quantile and not
    /// the peak, and its working set when it grew.
    #[must_use]
    pub fn inflight_updates(&self) -> Vec<proto::AttemptUsageUpdate> {
        let mut state = self.state.lock();
        let percent = u64::from(state.cpu_policy.inflight_report_delta_percent.get());
        let quantile = state.cpu_policy.window_quantile;
        let mut updates = Vec::new();
        for attempt in &mut state.attempts {
            let cpu = attempt.cpu_window.settled_quantile(quantile);
            let cpu_changed = cpu.is_some_and(|cpu| {
                let delta = cpu.abs_diff(attempt.last_reported_cpu_millicores);
                delta > 0
                    && (delta >= 500
                        || u128::from(delta) * 100
                            >= u128::from(attempt.last_reported_cpu_millicores)
                                * u128::from(percent))
            });
            let memory_delta = attempt
                .last_working_set_bytes
                .saturating_sub(attempt.last_reported_memory_bytes);
            let memory_changed = memory_delta > 0
                && (memory_delta >= 256 * 1024 * 1024
                    || u128::from(memory_delta) * 100
                        >= u128::from(attempt.last_reported_memory_bytes) * u128::from(percent));
            if !cpu_changed && !memory_changed {
                continue;
            }
            // Zero means "no CPU estimate in this report".
            let reported_cpu = cpu.filter(|_| cpu_changed).unwrap_or(0);
            updates.push(proto::AttemptUsageUpdate {
                attempt: attempt.attempt.as_str().to_owned(),
                observed_cpu_millicores: reported_cpu,
                working_set_memory_bytes: attempt.last_working_set_bytes,
            });
            if cpu_changed {
                attempt.last_reported_cpu_millicores = reported_cpu;
            }
            attempt.last_reported_memory_bytes = attempt
                .last_reported_memory_bytes
                .max(attempt.last_working_set_bytes);
        }
        updates
    }

    fn cpu_totals(&self, interval: (Tick, Tick)) -> [TierUsage; 3] {
        let state = self.state.lock();
        let mut tiers = [TierUsage::default(); 3];
        for attempt in &state.attempts {
            let usage = &mut tiers[attempt.tier.dispatch_index()];
            usage.observed = usage
                .observed
                .saturating_add(attempt.observed_cpu_millicores);
            usage.psi = usage.psi.max(attempt.cpu_psi_percent);
            if attempt.guaranteed {
                usage.guaranteed = usage
                    .guaranteed
                    .saturating_add(attempt.reserved_cpu_millicores);
            } else {
                usage.elastic = usage
                    .elastic
                    .saturating_add(attempt.observed_cpu_millicores);
            }
            let discount = attempt
                .cpu_interval
                .filter(|(start, end, _)| !attempt.guaranteed && (*start, *end) == interval)
                .map_or(0, |(_, _, instant)| {
                    instant.min(attempt.observed_cpu_millicores)
                });
            usage.discountable = usage.discountable.saturating_add(discount);
            if discount == 0 {
                usage.undiscounted_psi = usage.undiscounted_psi.max(attempt.cpu_psi_percent);
            }
        }
        tiers
    }

    /// Creates a new registry configured with `memory` and `disk` soft-ceiling policies.
    #[must_use]
    pub fn new(cpu: CpuTuning, memory: MemoryTuning, disk: DiskTuning) -> Self {
        Self {
            state: Arc::new(Mutex::new(RegistryState {
                cpu_policy: cpu,
                memory_policy: memory,
                disk_policy: disk,
                attempts: Vec::new(),
                quiescence: QuiescenceGate::new(),
                load: None,
                last_admitted_assign_seq: 0,
                session_generation: 0,
            })),
        }
    }

    /// Registers a running attempt and returns an RAII guard that unregisters it on drop if not
    /// explicitly finished via [`TrackedAttemptGuard::finish`].
    #[must_use]
    pub fn register(&self, registration: AttemptRegistration) -> TrackedAttemptGuard {
        let attempt = registration.attempt.clone();
        let mut state = self.state.lock();
        let memory_soft = (state.memory_policy.enforcement == MemoryEnforcement::Soft)
            .then(|| {
                soft_ceiling(
                    registration.reserved_memory_bytes,
                    state.memory_policy.headroom_percent,
                )
                .map(|limit| {
                    SoftCeilingMonitor::new(
                        limit,
                        state.memory_policy.soft_samples,
                        Some(state.memory_policy.soft_spike_percent.get()),
                    )
                })
            })
            .flatten();
        let disk_soft = (state.disk_policy.enforcement == DiskEnforcement::Soft)
            .then(|| {
                soft_ceiling(
                    registration.reserved_disk_bytes,
                    state.disk_policy.headroom_percent,
                )
                .map(|limit| SoftCeilingMonitor::new(limit, state.disk_policy.soft_samples, None))
            })
            .flatten();
        let cpu_window = CpuWindow::new(
            state.cpu_policy.sustained_window.get(),
            state.cpu_policy.sample_interval.get(),
        );
        state.attempts.retain(|entry| entry.attempt != attempt);
        state.attempts.push(TrackedAttempt {
            attempt: registration.attempt,
            attempt_dir: registration.attempt_dir,
            side_channel_dir: registration.side_channel_dir,
            cgroup: None,
            pgid: None,
            accounting_pid: None,
            reserved_memory_bytes: registration.reserved_memory_bytes,
            reserved_cpu_millicores: registration.reserved_cpu_millicores,
            guaranteed: registration.guaranteed,
            tier: registration
                .priority
                .map_or(PriorityTier::Gate, PriorityTier::from_priority),
            cpu_psi_previous: None,
            cpu_psi_percent: None,
            last_reported_cpu_millicores: registration.reserved_cpu_millicores,
            last_reported_memory_bytes: registration.reserved_memory_bytes,
            last_working_set_bytes: 0,
            cpu_previous: None,
            cpu_interval: None,
            cpu_window,
            observed_cpu_millicores: 0,
            reserved_disk_bytes: registration.reserved_disk_bytes,
            last_memory_bytes: 0,
            last_disk_bytes: 0,
            usage: AttemptUsage::default(),
            memory_soft,
            disk_soft,
            killing: false,
            kill: registration.kill,
        });
        drop(state);
        TrackedAttemptGuard {
            registry: self.clone(),
            attempt: Some(attempt),
        }
    }

    /// Records the process group ID for `attempt` so soft memory sampling can fall back to
    /// process-group RSS when no `cgroup` is attached.
    pub fn set_pgid(&self, attempt: &AttemptId, pgid: u32) {
        let mut state = self.state.lock();
        if let Some(entry) = state
            .attempts
            .iter_mut()
            .find(|entry| &entry.attempt == attempt)
        {
            entry.pgid = Some(pgid);
        }
    }

    /// Marks `attempt` as already terminating so pressure monitors will not select it again.
    pub fn mark_killing(&self, attempt: &AttemptId) {
        let mut state = self.state.lock();
        if let Some(entry) = state
            .attempts
            .iter_mut()
            .find(|entry| &entry.attempt == attempt)
        {
            entry.killing = true;
        }
    }

    /// Removes `attempt` from active tracking, releases the victim side of the quiescence gate,
    /// and returns its accumulated [`AttemptUsage`].
    #[must_use]
    pub fn finish(&self, attempt: &AttemptId) -> AttemptUsage {
        let mut state = self.state.lock();
        let quantile = state.cpu_policy.window_quantile;
        let usage = state
            .attempts
            .iter()
            .position(|entry| &entry.attempt == attempt)
            .map_or_else(AttemptUsage::default, |index| {
                state.attempts.remove(index).usage_snapshot(quantile)
            });
        state.quiescence.on_victim_removed(attempt);
        usage
    }

    /// Notifies the quiescence gate that `attempt`'s `.graveyard` entry has finished (or failed).
    pub fn on_graveyard_processed(&self, attempt: &AttemptId) {
        self.state.lock().quiescence.on_graveyard_processed(attempt);
    }

    /// Returns whether no prior pressure kill is waiting for attempt or graveyard cleanup.
    #[must_use]
    pub fn is_quiescence_settled(&self) -> bool {
        self.state.lock().quiescence.is_settled()
    }

    /// Returns the last discovered `cgroup` path for `attempt`, if any.
    #[must_use]
    pub fn cgroup_path(&self, attempt: &AttemptId) -> Option<PathBuf> {
        self.state
            .lock()
            .attempts
            .iter()
            .find(|entry| &entry.attempt == attempt)
            .and_then(|entry| entry.cgroup.clone())
    }

    /// Returns a snapshot of accumulated [`AttemptUsage`] for `attempt` while it is still active.
    #[must_use]
    pub fn current_usage(&self, attempt: &AttemptId) -> Option<AttemptUsage> {
        let state = self.state.lock();
        let quantile = state.cpu_policy.window_quantile;
        state
            .attempts
            .iter()
            .find(|entry| &entry.attempt == attempt)
            .map(|entry| entry.usage_snapshot(quantile))
    }

    /// Returns the number of currently registered active attempts.
    #[must_use]
    pub fn active_count(&self) -> usize {
        self.state.lock().attempts.len()
    }
}

/// RAII guard unregistering an active attempt from [`SamplingRegistry`] on drop.
#[derive(Debug)]
pub struct TrackedAttemptGuard {
    registry: SamplingRegistry,
    attempt: Option<AttemptId>,
}

impl TrackedAttemptGuard {
    /// Unregisters the attempt and returns its accumulated [`AttemptUsage`].
    #[must_use]
    pub fn finish(mut self) -> AttemptUsage {
        self.attempt
            .take()
            .map_or_else(AttemptUsage::default, |attempt| {
                self.registry.finish(&attempt)
            })
    }
}

impl Drop for TrackedAttemptGuard {
    fn drop(&mut self) {
        if let Some(attempt) = self.attempt.take() {
            let _ = self.registry.finish(&attempt);
        }
    }
}

/// Snapshot of one active attempt's paths collected under lock before performing filesystem I/O.
struct SampleTarget {
    index: usize,
    attempt: AttemptId,
    attempt_dir: PathBuf,
    side_channel_dir: PathBuf,
    cgroup: Option<PathBuf>,
    pgid: Option<u32>,
    accounting_pid: Option<u32>,
}

/// Periodic worker resource sampler and pressure-kill driver (`§5.8`, `§6.4`).
#[derive(Debug)]
pub struct WorkerSampler<P> {
    config: SamplingConfig,
    registry: SamplingRegistry,
    probe: P,
    memory_pressure: MemoryPressureMonitor,
    disk_pressure: DiskPressureMonitor,
    cpu_previous: Option<(Tick, CpuPoolSample, u64)>,
    cpu_load: Option<proto::WorkerLoad>,
    cpu_sample_seq: u64,
    cpu_session_generation: u64,
}

impl<P: SampleProbe> WorkerSampler<P> {
    /// Creates a new [`WorkerSampler`] with its own [`SamplingRegistry`].
    #[must_use]
    pub fn new(config: SamplingConfig, probe: P) -> Self {
        let registry = SamplingRegistry::new(config.cpu, config.memory, config.disk);
        Self::with_registry(config, registry, probe)
    }

    /// Creates a [`WorkerSampler`] attached to an existing [`SamplingRegistry`].
    #[must_use]
    pub fn with_registry(config: SamplingConfig, registry: SamplingRegistry, probe: P) -> Self {
        let memory_pressure = MemoryPressureMonitor::new(
            config.memory.pressure_stall_percent,
            config.memory.reserve.get().get(),
            config.memory.pressure_kill_after.get(),
        );
        let disk_pressure = DiskPressureMonitor::new(
            config.disk.pressure_free_percent,
            config.disk_per_instance_bytes,
            config.disk.pressure_kill_after.get(),
        );
        Self {
            config,
            registry,
            probe,
            memory_pressure,
            disk_pressure,
            cpu_previous: None,
            cpu_load: None,
            cpu_sample_seq: 0,
            cpu_session_generation: 0,
        }
    }

    /// Samples CPU counters at the supplied monotonic time.
    pub fn sample_cpu(&mut self, now: Tick) {
        let (session_generation, admitted) = {
            let state = self.registry.state.lock();
            (state.session_generation, state.last_admitted_assign_seq)
        };
        if session_generation != self.cpu_session_generation {
            self.cpu_previous = None;
            self.cpu_load = None;
            self.cpu_session_generation = session_generation;
        }
        let sample = self.probe.read_cpu_pool(self.config.memory_pool.as_deref());
        self.sample_attempt_cpu(now);
        if sample.usage_usec.is_none() {
            self.cpu_previous = None;
            self.registry.state.lock().load = None;
            return;
        }
        let Some((previous_at, previous, observed_assign_seq)) =
            self.cpu_previous.replace((now, sample, admitted))
        else {
            return;
        };
        let elapsed = now.saturating_duration_since(previous_at).as_micros();
        let Some((current, before)) = sample.usage_usec.zip(previous.usage_usec) else {
            self.registry.state.lock().load = None;
            return;
        };
        let Some(delta) = current.checked_sub(before) else {
            self.registry.state.lock().load = None;
            return;
        };
        if elapsed == 0 {
            return;
        }
        let instant =
            u64::try_from(u128::from(delta).saturating_mul(1000) / elapsed).unwrap_or(u64::MAX);
        let old = self
            .cpu_load
            .map_or(instant, |load| load.observed_cpu_millicores);
        let window = self.config.cpu.decay_window.get().as_micros();
        let observed = if instant >= old {
            instant
        } else {
            let decay =
                u128::from(old - instant).saturating_mul(elapsed) / window.saturating_add(elapsed);
            old.saturating_sub(u64::try_from(decay).unwrap_or(u64::MAX))
        };
        let psi_delta = sample
            .psi_total_usec
            .zip(previous.psi_total_usec)
            .and_then(|(current, before)| current.checked_sub(before))
            .unwrap_or(0);
        let psi = cpu_psi_percent(psi_delta, elapsed);
        self.cpu_sample_seq = self.cpu_sample_seq.saturating_add(1);
        let load = self.cpu_admission_load(observed, psi, observed_assign_seq, (previous_at, now));
        self.cpu_load = Some(load);
        let mut state = self.registry.state.lock();
        if state.session_generation == session_generation {
            state.load = Some(load);
        }
    }

    fn cpu_admission_load(
        &self,
        observed: u64,
        psi: u32,
        observed_assign_seq: u64,
        interval: (Tick, Tick),
    ) -> proto::WorkerLoad {
        let physical = self.config.physical_cpu_millicores;
        let cpu = &self.config.cpu;
        let headroom = u64::try_from(u128::from(physical) * u128::from(cpu.headroom_percent) / 100)
            .unwrap_or(u64::MAX);
        let tiers = self.registry.cpu_totals(interval);
        let totals = tiers
            .into_iter()
            .fold(TierUsage::default(), TierUsage::merge);
        let protected_used = observed.max(totals.guaranteed.saturating_add(totals.elastic));
        let saturated = cpu_saturated(
            cpu,
            physical,
            observed,
            psi,
            self.cpu_load.is_some_and(|load| load.cpu_saturated),
        );
        let tier_load = |tier: PriorityTier, previous: Option<proto::TierCpuLoad>| {
            let (retained, lower) = tiers.split_at(tier.dispatch_index() + 1);
            let retained = retained
                .iter()
                .copied()
                .fold(TierUsage::default(), TierUsage::merge);
            let lower = lower
                .iter()
                .copied()
                .fold(TierUsage::default(), TierUsage::merge);
            let reclaimed = lower.discountable;
            let retained_observed = retained
                .observed
                .saturating_add(lower.observed.saturating_sub(reclaimed));
            let usage = observed.saturating_sub(reclaimed).max(retained_observed);
            let tier_psi = match (reclaimed, retained.psi.max(lower.undiscounted_psi)) {
                (0, _) => psi,
                (_, Some(retained_psi)) => psi.min(retained_psi),
                (_, None) if retained_observed == 0 => 0,
                (_, None) => psi,
            };
            let saturated = cpu_saturated(
                cpu,
                physical,
                usage,
                tier_psi,
                previous.is_some_and(|load| load.saturated),
            );
            proto::TierCpuLoad {
                observed_millicores: usage,
                saturated,
                elastic_millicores: retained.elastic,
                cpu_psi_percent: Some(tier_psi),
            }
        };
        proto::WorkerLoad {
            observed_cpu_millicores: observed,
            non_guaranteed_observed_cpu_millicores: totals.elastic,
            cpu_psi_percent: psi,
            cpu_saturated: saturated,
            reclaimable_cpu_millicores: if saturated {
                0
            } else {
                physical
                    .saturating_sub(protected_used)
                    .saturating_sub(headroom)
            },
            sample_seq: self.cpu_sample_seq,
            observed_assign_seq,
            gate_cpu: Some(tier_load(
                PriorityTier::Gate,
                self.cpu_load.and_then(|load| load.gate_cpu),
            )),
            interactive_cpu: Some(tier_load(
                PriorityTier::Interactive,
                self.cpu_load.and_then(|load| load.interactive_cpu),
            )),
        }
    }

    fn sample_attempt_cpu(&self, now: Tick) {
        for target in self.collect_targets() {
            let Some(cgroup) = target.cgroup.or_else(|| {
                self.probe
                    .read_attempt_cgroup_path(&target.side_channel_dir)
            }) else {
                continue;
            };
            let sample = self.probe.read_attempt_cgroup(&cgroup);
            let mut state = self.registry.state.lock();
            let Some(entry) = state
                .attempts
                .get_mut(target.index)
                .filter(|entry| entry.attempt == target.attempt)
            else {
                continue;
            };
            if sample.observed() {
                entry.usage.sampled = true;
            }
            entry.cgroup = Some(cgroup);
            entry.usage.record_oom_kills(sample.oom_kills);
            if let Some(cpu_psi_total_usec) = sample.cpu_psi_total_usec {
                entry
                    .usage
                    .record_cpu_pressure(Duration::from_micros(cpu_psi_total_usec));
            }
            let pressure = sample.cpu_psi_total_usec.map(|total| (now, total));
            let previous_pressure = std::mem::replace(&mut entry.cpu_psi_previous, pressure);
            entry.cpu_psi_percent =
                pressure
                    .zip(previous_pressure)
                    .map(|((_, total), (at, before))| {
                        cpu_psi_percent(
                            total.saturating_sub(before),
                            now.saturating_duration_since(at).as_micros(),
                        )
                    });
            if let Some(memory) = sample
                .working_set_memory_bytes
                .or(sample.current_memory_bytes)
                .filter(|value| *value > 0)
            {
                entry.last_working_set_bytes = memory;
                entry.usage.record_working_set(memory);
            }
            let Some(cpu) = sample.cpu_time else { continue };
            entry.usage.record_cpu_time(cpu);
            entry.cpu_window.record(now, cpu);
            let Some((previous_at, previous)) = entry.cpu_previous.replace((now, cpu)) else {
                continue;
            };
            let elapsed = now.saturating_duration_since(previous_at).as_micros();
            let Some(delta) = cpu.checked_sub(previous) else {
                continue;
            };
            if elapsed == 0 {
                continue;
            }
            let instant =
                u64::try_from(delta.as_micros().saturating_mul(1000) / elapsed).unwrap_or(u64::MAX);
            entry.cpu_interval = Some((previous_at, now, instant));
            let old = entry.observed_cpu_millicores;
            entry.observed_cpu_millicores = if instant >= old {
                instant
            } else {
                let decay = u128::from(old - instant).saturating_mul(elapsed)
                    / self
                        .config
                        .cpu
                        .decay_window
                        .get()
                        .as_micros()
                        .saturating_add(elapsed);
                old.saturating_sub(u64::try_from(decay).unwrap_or(u64::MAX))
            };
        }
    }

    /// Returns a cloneable [`SamplingRegistry`] handle for registering active attempts.
    #[must_use]
    pub fn registry(&self) -> SamplingRegistry {
        self.registry.clone()
    }

    /// Returns a reference to the underlying probe.
    #[must_use]
    pub const fn probe(&self) -> &P {
        &self.probe
    }

    /// Samples every active attempt's `cgroup` memory, `CPU`, and `OOM` counters, and enforces
    /// per-attempt soft memory ceilings when configured.
    ///
    /// Returns the list of attempts terminated by soft memory ceiling breaches during this pass.
    pub fn sample_memory_attempts(&self) -> Vec<AttemptId> {
        let targets = self.collect_targets();
        let mut killed = Vec::new();
        for target in targets {
            let cgroup = target.cgroup.or_else(|| {
                self.probe
                    .read_attempt_cgroup_path(&target.side_channel_dir)
            });
            if let Some(cgroup) = cgroup {
                let sample = self.probe.read_attempt_cgroup(&cgroup);
                if let Some(victim) =
                    self.apply_memory_sample(&target.attempt, Some(cgroup), sample)
                {
                    killed.push(victim);
                }
            } else if let Some(pgid) = target.pgid {
                let accounting_pid = target.accounting_pid.or_else(|| {
                    let bytes =
                        gang_os::fs::read_optional(&target.side_channel_dir.join("report.pid"))
                            .ok()??;
                    std::str::from_utf8(&bytes)
                        .ok()?
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                });
                if let Some(pid) = accounting_pid {
                    let mut state = self.registry.state.lock();
                    if let Some(entry) = state
                        .attempts
                        .iter_mut()
                        .find(|entry| entry.attempt == target.attempt)
                    {
                        entry.accounting_pid = Some(pid);
                    }
                }
                let Some(bytes) = self.probe.read_attempt_tree_memory(pgid, accounting_pid) else {
                    continue;
                };
                let sample = AttemptCgroupSample {
                    current_memory_bytes: Some(bytes),
                    ..AttemptCgroupSample::default()
                };
                if let Some(victim) = self.apply_memory_sample(&target.attempt, None, sample) {
                    killed.push(victim);
                }
            }
        }
        killed
    }

    /// Samples every active attempt's scratch directory disk usage and enforces per-attempt soft
    /// disk ceilings (`KillReason::DiskLimit`) when configured.
    ///
    /// Returns the list of attempts terminated by soft disk ceiling breaches during this pass.
    pub fn sample_disk_attempts(&self) -> Vec<AttemptId> {
        let targets = self.collect_targets();
        let mut killed = Vec::new();
        for target in targets {
            let Some(bytes) = self.probe.read_attempt_disk(&target.attempt_dir) else {
                continue;
            };
            if let Some(victim) = self.apply_disk_sample(&target.attempt, bytes) {
                killed.push(victim);
            }
        }
        killed
    }

    /// Polls the worker's action memory pool `PSI` and available bytes at monotonic `now`.
    ///
    /// When sustained shortage triggers a kill, refreshes active attempts' memory usage, selects
    /// the victim via [`pick_pressure_victim`], triggers [`proto::KillReason::Memory`], and opens
    /// the post-kill [`QuiescenceGate`].
    pub fn poll_memory_pressure(&mut self, now: Tick) -> Option<AttemptId> {
        if self.config.memory.enforcement != MemoryEnforcement::Pressure {
            return None;
        }
        let pool = self.config.memory_pool.as_deref()?;
        let sample = self.probe.read_memory_pool(pool);
        let settled = self.registry.is_quiescence_settled();
        if !self
            .memory_pressure
            .observe(sample.psi_total_us, sample.available_bytes, settled, now)
        {
            return None;
        }
        let _ = self.sample_memory_attempts();
        self.kill_pressure_victim(PressureResource::Memory)
    }

    /// Polls `statvfs` free space (with graveyard credit) at monotonic `now`.
    ///
    /// When sustained disk pressure triggers a kill, refreshes active attempts' disk usage, selects
    /// the victim via [`pick_pressure_victim`], triggers [`proto::KillReason::DiskPressure`], and
    /// opens the post-kill [`QuiescenceGate`] awaiting graveyard cleanup.
    pub fn poll_disk_pressure(&mut self, now: Tick) -> Option<AttemptId> {
        if self.config.disk.enforcement != DiskEnforcement::Pressure {
            return None;
        }
        let sample = self.probe.read_disk_space(&self.config.work_directory);
        let settled = self.registry.is_quiescence_settled();
        if !self.disk_pressure.observe(sample, settled, now) {
            return None;
        }
        let _ = self.sample_disk_attempts();
        self.kill_pressure_victim(PressureResource::Disk)
    }

    /// Runs the periodic sampling and pressure-polling loop until `stop` completes.
    pub async fn run<K: Clock>(mut self, clock: &K, stop: impl Future<Output = ()> + Send) {
        let mut stop = pin!(stop);
        let start = clock.monotonic();
        let mem_sample_every = self.config.memory.sample_interval.get();
        let disk_sample_every = self.config.disk.sample_interval.get();
        let cpu_sample_every = self.config.cpu.sample_interval.get();
        let mem_pressure_every = (self.config.memory.enforcement == MemoryEnforcement::Pressure
            && self.config.memory_pool.is_some())
        .then(|| self.config.memory.pressure_poll_interval.get());
        let disk_pressure_every = (self.config.disk.enforcement == DiskEnforcement::Pressure)
            .then(|| self.config.disk.pressure_poll_interval.get());

        let mut next_mem_sample = start + mem_sample_every;
        let mut next_disk_sample = start + disk_sample_every;
        let mut next_cpu_sample = start + cpu_sample_every;
        let mut next_mem_pressure = mem_pressure_every.map(|interval| start + interval);
        let mut next_disk_pressure = disk_pressure_every.map(|interval| start + interval);

        loop {
            let mut next_due = next_mem_sample.min(next_disk_sample).min(next_cpu_sample);
            if let Some(tick) = next_mem_pressure {
                next_due = next_due.min(tick);
            }
            if let Some(tick) = next_disk_pressure {
                next_due = next_due.min(tick);
            }
            tokio::select! {
                biased;
                () = &mut stop => return,
                () = clock.sleep_until(next_due) => {}
            }
            let now = clock.monotonic();
            if now >= next_cpu_sample {
                self.sample_cpu(now);
                next_cpu_sample = advance_schedule(next_cpu_sample, now, cpu_sample_every);
            }
            if now >= next_mem_sample {
                let _ = self.sample_memory_attempts();
                next_mem_sample = advance_schedule(next_mem_sample, now, mem_sample_every);
            }
            if now >= next_disk_sample {
                let _ = self.sample_disk_attempts();
                next_disk_sample = advance_schedule(next_disk_sample, now, disk_sample_every);
            }
            if let (Some(due), Some(interval)) = (next_mem_pressure, mem_pressure_every)
                && now >= due
            {
                let _ = self.poll_memory_pressure(now);
                next_mem_pressure = Some(advance_schedule(due, now, interval));
            }
            if let (Some(due), Some(interval)) = (next_disk_pressure, disk_pressure_every)
                && now >= due
            {
                let _ = self.poll_disk_pressure(now);
                next_disk_pressure = Some(advance_schedule(due, now, interval));
            }
        }
    }

    fn collect_targets(&self) -> Vec<SampleTarget> {
        let state = self.registry.state.lock();
        state
            .attempts
            .iter()
            .enumerate()
            .map(|(index, entry)| SampleTarget {
                index,
                attempt: entry.attempt.clone(),
                attempt_dir: entry.attempt_dir.clone(),
                side_channel_dir: entry.side_channel_dir.clone(),
                cgroup: entry.cgroup.clone(),
                pgid: entry.pgid,
                accounting_pid: entry.accounting_pid,
            })
            .collect()
    }

    fn apply_memory_sample(
        &self,
        attempt: &AttemptId,
        cgroup: Option<PathBuf>,
        sample: AttemptCgroupSample,
    ) -> Option<AttemptId> {
        let trigger = {
            let mut state = self.registry.state.lock();
            let entry = state
                .attempts
                .iter_mut()
                .find(|entry| &entry.attempt == attempt)?;
            if let Some(cgroup) = cgroup {
                entry.cgroup = Some(cgroup);
            }
            if !sample.observed() {
                return None;
            }
            entry.usage.sampled = true;
            if let Some(current) = sample
                .working_set_memory_bytes
                .or(sample.current_memory_bytes)
                .filter(|value| *value > 0)
            {
                entry.usage.record_working_set(current);
                entry.last_working_set_bytes = current;
            }
            if let Some(peak) = sample.peak_memory_bytes {
                entry.usage.record_memory(peak);
            }
            if let Some(cpu_time) = sample.cpu_time {
                entry.usage.record_cpu_time(cpu_time);
            }
            if let Some(cpu_psi_total_usec) = sample.cpu_psi_total_usec {
                entry
                    .usage
                    .record_cpu_pressure(Duration::from_micros(cpu_psi_total_usec));
            }
            entry.usage.record_oom_kills(sample.oom_kills);
            let observed = sample
                .working_set_memory_bytes
                .filter(|value| *value > 0)
                .or(sample.current_memory_bytes)
                .or(sample.peak_memory_bytes)
                .unwrap_or(0);
            entry.last_memory_bytes = observed;
            if !entry.killing
                && !entry.kill.is_killed()
                && let Some(soft) = entry.memory_soft.as_mut()
                && soft.observe(observed) == SoftVerdict::Kill
            {
                entry.killing = true;
                Some(entry.kill.clone())
            } else {
                None
            }
        };
        let kill = trigger?;
        if kill.kill(proto::KillReason::Memory) {
            tracing::warn!(%attempt, "killing attempt for exceeding soft memory ceiling");
            Some(attempt.clone())
        } else {
            None
        }
    }

    fn apply_disk_sample(&self, attempt: &AttemptId, bytes: u64) -> Option<AttemptId> {
        let trigger = {
            let mut state = self.registry.state.lock();
            let entry = state
                .attempts
                .iter_mut()
                .find(|entry| &entry.attempt == attempt)?;
            entry.usage.sampled = true;
            entry.usage.record_disk(bytes);
            entry.last_disk_bytes = bytes;
            if !entry.killing
                && !entry.kill.is_killed()
                && let Some(soft) = entry.disk_soft.as_mut()
                && soft.observe(bytes) == SoftVerdict::Kill
            {
                entry.killing = true;
                Some(entry.kill.clone())
            } else {
                None
            }
        };
        let kill = trigger?;
        if kill.kill(proto::KillReason::DiskLimit) {
            tracing::warn!(%attempt, bytes, "killing attempt for exceeding soft disk ceiling");
            Some(attempt.clone())
        } else {
            None
        }
    }

    /// Kills the attempt chosen by [`pick_pressure_victim`] over each attempt's latest usage. Memory
    /// usage is the working set, so page cache an attempt can drop never makes it the victim.
    fn kill_pressure_victim(&mut self, resource: PressureResource) -> Option<AttemptId> {
        let selected = {
            let mut state = self.registry.state.lock();
            if !state.quiescence.is_settled() {
                return None;
            }
            let candidates = state.attempts.iter().map(|entry| {
                let (usage, reserved) = match resource {
                    PressureResource::Memory => {
                        (entry.last_memory_bytes, entry.reserved_memory_bytes)
                    }
                    PressureResource::Disk => (entry.last_disk_bytes, entry.reserved_disk_bytes),
                };
                PressureCandidate {
                    item: entry.attempt.clone(),
                    usage,
                    reserved,
                    finished_or_killing: entry.killing || entry.kill.is_killed(),
                }
            });
            let victim = pick_pressure_victim(candidates)?;
            let entry = state
                .attempts
                .iter_mut()
                .find(|entry| entry.attempt == victim)?;
            entry.killing = true;
            let trigger = entry.kill.clone();
            state
                .quiescence
                .begin_kill(victim.clone(), matches!(resource, PressureResource::Disk));
            Some((victim, trigger))
        };
        let (victim, trigger) = selected?;
        let reason = match resource {
            PressureResource::Memory => proto::KillReason::Memory,
            PressureResource::Disk => proto::KillReason::DiskPressure,
        };
        self.memory_pressure.reset();
        self.disk_pressure.reset();
        if trigger.kill(reason) {
            tracing::warn!(%victim, ?reason, "killing pressure victim");
            Some(victim)
        } else {
            None
        }
    }
}

/// Which resource triggered a worker-wide pressure kill.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PressureResource {
    Memory,
    Disk,
}

/// Advances a periodic tick schedule strictly past `now` without catching up missed ticks.
fn advance_schedule(previous_due: Tick, now: Tick, interval: Duration) -> Tick {
    let next = previous_due + interval;
    if next > now { next } else { now + interval }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::num::NonZeroU32;
    use std::sync::Arc;
    use std::time::Duration;

    use gang_clock::{TestClock, Tick};
    use gang_config::DiskEnforcement;
    use gang_config::DiskTuning;
    use gang_config::MemoryEnforcement;
    use gang_config::MemoryTuning;
    use gang_reapi::leadingterm::gang::worker::v1::KillReason;
    use gang_scheduler::DiskSample;
    use gang_types::{AttemptId, HeadroomPercent};
    use gang_types::{NonZeroBytes, NonZeroDuration, Percent};
    use parking_lot::Mutex;

    use super::*;

    #[test]
    fn process_tree_includes_reparented_session_members_and_descendants() {
        let processes = [
            (10, 1, 10, 10),
            (20, 10, 20, 20),
            (21, 20, 21, 20),
            (22, 1, 22, 20),
            (23, 22, 23, 23),
            (30, 1, 30, 30),
        ];
        assert_eq!(
            collect_process_tree_pids(processes, 20, true),
            [20, 21, 22, 23].into_iter().collect()
        );
        assert_eq!(
            collect_process_tree_pids(processes, 10, false),
            [10, 20, 21].into_iter().collect()
        );
    }

    #[test]
    fn parses_process_stat_and_proportional_memory() {
        assert_eq!(
            parse_proc_stat("123 (foo (bar)) S 42 123 123 0"),
            Some((42, 123, 123))
        );
        assert_eq!(parse_proc_stat("123 (broken) S 42"), None);
        assert_eq!(
            parse_memory_kib("Rss: 30 kB\nPss: 17 kB\n", "Pss:"),
            Some(17 * 1024)
        );
        assert_eq!(parse_memory_kib("Rss: 30 kB\n", "Pss:"), None);
    }

    #[derive(Default)]
    struct FakeProbeState {
        cgroups: HashMap<PathBuf, PathBuf>,
        attempt_cgroup: HashMap<PathBuf, AttemptCgroupSample>,
        attempt_disk: HashMap<PathBuf, u64>,
        memory_pool: MemoryPoolSample,
        cpu_pool: CpuPoolSample,
        disk_space: Option<DiskSample>,
    }

    #[derive(Clone, Default)]
    struct FakeProbe {
        state: Arc<Mutex<FakeProbeState>>,
    }

    impl FakeProbe {
        fn set_cgroup_path(&self, side_channel_dir: &Path, cgroup: PathBuf) {
            self.state
                .lock()
                .cgroups
                .insert(side_channel_dir.to_path_buf(), cgroup);
        }

        fn set_attempt_cgroup(&self, cgroup: &Path, sample: AttemptCgroupSample) {
            self.state
                .lock()
                .attempt_cgroup
                .insert(cgroup.to_path_buf(), sample);
        }

        fn set_attempt_disk(&self, attempt_dir: &Path, bytes: u64) {
            self.state
                .lock()
                .attempt_disk
                .insert(attempt_dir.to_path_buf(), bytes);
        }

        fn set_memory_pool(&self, sample: MemoryPoolSample) {
            self.state.lock().memory_pool = sample;
        }

        fn set_cpu_pool(&self, sample: CpuPoolSample) {
            self.state.lock().cpu_pool = sample;
        }

        fn set_disk_space(&self, sample: Option<DiskSample>) {
            self.state.lock().disk_space = sample;
        }
    }

    impl SampleProbe for FakeProbe {
        fn read_attempt_cgroup_path(&self, side_channel_dir: &Path) -> Option<PathBuf> {
            self.state.lock().cgroups.get(side_channel_dir).cloned()
        }

        fn read_attempt_cgroup(&self, cgroup: &Path) -> AttemptCgroupSample {
            self.state
                .lock()
                .attempt_cgroup
                .get(cgroup)
                .copied()
                .unwrap_or_default()
        }

        fn read_attempt_disk(&self, attempt_dir: &Path) -> Option<u64> {
            self.state.lock().attempt_disk.get(attempt_dir).copied()
        }

        fn read_memory_pool(&self, _pool_cgroup: &Path) -> MemoryPoolSample {
            self.state.lock().memory_pool
        }

        fn read_cpu_pool(&self, _pool_cgroup: Option<&Path>) -> CpuPoolSample {
            self.state.lock().cpu_pool
        }

        fn read_disk_space(&self, _work_dir: &Path) -> Option<DiskSample> {
            self.state.lock().disk_space
        }
    }

    fn t(ms: u64) -> Tick {
        Tick::ORIGIN + Duration::from_millis(ms)
    }

    fn base_config() -> SamplingConfig {
        SamplingConfig {
            cpu: CpuTuning::default(),
            physical_cpu_millicores: 4_000,
            memory: MemoryTuning {
                enforcement: MemoryEnforcement::Pressure,
                reserve: NonZeroBytes::mib(100),
                pressure_stall_percent: Percent::from_percent(10),
                pressure_poll_interval: NonZeroDuration::from_millis(100),
                pressure_kill_after: NonZeroDuration::from_millis(200),
                sample_interval: NonZeroDuration::from_millis(100),
                headroom_percent: HeadroomPercent::from_percent(20),
                soft_samples: NonZeroU32::MIN.saturating_add(1),
                ..MemoryTuning::default()
            },
            disk: DiskTuning {
                enforcement: DiskEnforcement::Pressure,
                pressure_free_percent: Percent::from_percent(5),
                pressure_poll_interval: NonZeroDuration::from_millis(100),
                pressure_kill_after: NonZeroDuration::from_millis(200),
                sample_interval: NonZeroDuration::from_millis(100),
                headroom_percent: HeadroomPercent::from_percent(20),
                soft_samples: NonZeroU32::MIN,
                ..DiskTuning::default()
            },
            memory_pool: Some(PathBuf::from("/sys/fs/cgroup/actions")),
            work_directory: PathBuf::from("/work"),
            disk_per_instance_bytes: 80_000,
        }
    }

    #[test]
    fn cpu_load_reclaims_slack_and_uses_pressure_hysteresis() {
        let probe = FakeProbe::default();
        let mut sampler = WorkerSampler::new(base_config(), probe.clone());
        let registry = sampler.registry();
        probe.set_cpu_pool(CpuPoolSample {
            usage_usec: Some(0),
            psi_total_usec: Some(0),
        });
        sampler.sample_cpu(t(0));
        assert!(registry.cpu_load().is_none());
        registry.admit_assignment(7);
        probe.set_cpu_pool(CpuPoolSample {
            usage_usec: Some(1_000_000),
            psi_total_usec: Some(0),
        });
        sampler.sample_cpu(t(1_000));
        let cool = registry.cpu_load().expect("load");
        assert_eq!(cool.observed_cpu_millicores, 1_000);
        assert_eq!(cool.reclaimable_cpu_millicores, 2_400);
        assert_eq!(cool.observed_assign_seq, 0);
        assert!(!cool.cpu_saturated);
        probe.set_cpu_pool(CpuPoolSample {
            usage_usec: Some(2_000_000),
            psi_total_usec: Some(100_000),
        });
        sampler.sample_cpu(t(2_000));
        assert!(registry.cpu_load().expect("load").cpu_saturated);
        assert_eq!(registry.cpu_load().expect("load").observed_assign_seq, 7);
        probe.set_cpu_pool(CpuPoolSample {
            usage_usec: Some(3_000_000),
            psi_total_usec: Some(160_000),
        });
        sampler.sample_cpu(t(3_000));
        assert!(registry.cpu_load().expect("load").cpu_saturated);
        probe.set_cpu_pool(CpuPoolSample {
            usage_usec: Some(4_000_000),
            psi_total_usec: Some(200_000),
        });
        sampler.sample_cpu(t(4_000));
        assert!(!registry.cpu_load().expect("load").cpu_saturated);
        probe.set_cpu_pool(CpuPoolSample::default());
        sampler.sample_cpu(t(5_000));
        assert!(
            registry.cpu_load().is_none(),
            "missing counters must invalidate stale slack"
        );
        registry.start_session();
        assert!(registry.cpu_load().is_none());
    }

    #[test]
    fn saturated_cpu_load_only_blocks_priorities_at_or_below_the_burn()
    -> Result<(), Box<dyn std::error::Error>> {
        for (running_priority, guaranteed) in [(10, false), (100, false), (100, true), (200, false)]
        {
            let probe = FakeProbe::default();
            let mut config = base_config();
            config.physical_cpu_millicores = 16_000;
            let mut sampler = WorkerSampler::new(config, probe.clone());
            let registry = sampler.registry();
            let (kill, _) = kill_channel();
            let _running = registry.register(AttemptRegistration {
                attempt: AttemptId::try_new("running")?,
                attempt_dir: PathBuf::from("/work/running"),
                side_channel_dir: PathBuf::from("/side/running"),
                reserved_cpu_millicores: 250,
                guaranteed,
                priority: Some(running_priority),
                reserved_memory_bytes: 0,
                reserved_disk_bytes: 0,
                kill,
            });
            let cgroup = Path::new("/cg/running");
            probe.set_cgroup_path(Path::new("/side/running"), cgroup.to_path_buf());
            for (time, cpu, psi) in [(0, 0, 0), (1_000, 15_000_000, 200_000)] {
                probe.set_attempt_cgroup(
                    cgroup,
                    AttemptCgroupSample {
                        cpu_time: Some(Duration::from_micros(cpu)),
                        cpu_psi_total_usec: Some(psi),
                        ..AttemptCgroupSample::default()
                    },
                );
                probe.set_cpu_pool(CpuPoolSample {
                    usage_usec: Some(cpu),
                    psi_total_usec: Some(psi),
                });
                sampler.sample_cpu(t(time));
            }
            let load = registry.cpu_load().expect("load");
            assert!(load.cpu_saturated);
            assert!(
                registry.cpu_is_saturated(None),
                "old controller remains conservative"
            );
            for (incoming, budget) in [(200, load.gate_cpu), (100, load.interactive_cpu)] {
                let budget = budget.expect("tier budget");
                let blocked = guaranteed || incoming <= running_priority;
                assert_eq!(budget.saturated, blocked);
                assert_eq!(registry.cpu_is_saturated(Some(incoming)), blocked);
                assert_eq!(budget.observed_millicores, if blocked { 15_000 } else { 0 });
                assert_eq!(budget.cpu_psi_percent, Some(if blocked { 20 } else { 0 }));
            }
            probe.set_attempt_cgroup(cgroup, AttemptCgroupSample::default());
            probe.set_cpu_pool(CpuPoolSample {
                usage_usec: Some(30_000_000),
                psi_total_usec: Some(400_000),
            });
            sampler.sample_cpu(t(2_000));
            let gate = registry
                .cpu_load()
                .expect("load")
                .gate_cpu
                .expect("gate load");
            assert_eq!(gate.observed_millicores, 15_000, "missing attempt sample");
            assert!(gate.saturated, "stale use must not discount pool pressure");
        }
        Ok(())
    }

    #[test]
    fn mixed_tier_pressure_keeps_the_gate_psi_hysteresis() -> Result<(), Box<dyn std::error::Error>>
    {
        let probe = FakeProbe::default();
        let mut config = base_config();
        config.physical_cpu_millicores = 16_000;
        let mut sampler = WorkerSampler::new(config, probe.clone());
        let registry = sampler.registry();
        let mut guards = Vec::new();
        for (name, priority) in [("gate", 200), ("batch", 10)] {
            let (kill, _) = kill_channel();
            let side_channel_dir = PathBuf::from("/side").join(name);
            probe.set_cgroup_path(&side_channel_dir, PathBuf::from("/cg").join(name));
            guards.push(registry.register(AttemptRegistration {
                attempt: AttemptId::try_new(name)?,
                attempt_dir: PathBuf::from("/work").join(name),
                side_channel_dir,
                reserved_cpu_millicores: 0,
                guaranteed: false,
                priority: Some(priority),
                reserved_memory_bytes: 0,
                reserved_disk_bytes: 0,
                kill,
            }));
        }
        for (second, gate_psi, blocked) in [
            (0, 0, false),
            (1, 0, false),
            (2, 200_000, true),
            (3, 260_000, true),
            (4, 260_000, false),
        ] {
            for (name, cpu, psi) in [
                ("gate", 1_000_000, gate_psi),
                ("batch", 12_000_000, second * 200_000),
            ] {
                let cgroup = PathBuf::from("/cg").join(name);
                probe.set_attempt_cgroup(
                    &cgroup,
                    AttemptCgroupSample {
                        cpu_time: Some(Duration::from_micros(second * cpu)),
                        cpu_psi_total_usec: Some(psi),
                        ..AttemptCgroupSample::default()
                    },
                );
            }
            probe.set_cpu_pool(CpuPoolSample {
                usage_usec: Some(second * 13_000_000),
                psi_total_usec: Some(second * 250_000),
            });
            sampler.sample_cpu(t(second * 1_000));
            if second > 0 {
                assert!(registry.cpu_is_saturated(Some(10)));
                assert_eq!(
                    registry.cpu_is_saturated(Some(200)),
                    blocked,
                    "sample {second}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn cpu_load_reclaims_only_unprotected_reservations() -> Result<(), Box<dyn std::error::Error>> {
        for (guaranteed, expected_reclaimable) in [(false, 7_600), (true, 0)] {
            assert_cpu_reservation_protection(guaranteed, expected_reclaimable)?;
        }
        Ok(())
    }

    fn assert_cpu_reservation_protection(
        guaranteed: bool,
        expected_reclaimable: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let probe = FakeProbe::default();
        let mut config = base_config();
        config.physical_cpu_millicores = 16_000;
        let mut sampler = WorkerSampler::new(config, probe.clone());
        let registry = sampler.registry();
        let (reserved_kill, _) = kill_channel();
        let (normal_kill, _) = kill_channel();
        let _reserved = registry.register(AttemptRegistration {
            attempt: AttemptId::try_new("reserved")?,
            attempt_dir: PathBuf::from("/work/reserved"),
            side_channel_dir: PathBuf::from("/side/reserved"),
            reserved_cpu_millicores: 8_000,
            guaranteed,
            priority: None,
            reserved_memory_bytes: 0,
            reserved_disk_bytes: 0,
            kill: reserved_kill,
        });
        let _normal = registry.register(AttemptRegistration {
            attempt: AttemptId::try_new("normal")?,
            attempt_dir: PathBuf::from("/work/normal"),
            side_channel_dir: PathBuf::from("/side/normal"),
            reserved_cpu_millicores: 6_000,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 0,
            reserved_disk_bytes: 0,
            kill: normal_kill,
        });
        probe.set_cgroup_path(Path::new("/side/normal"), PathBuf::from("/cg/normal"));
        probe.set_attempt_cgroup(
            Path::new("/cg/normal"),
            AttemptCgroupSample {
                cpu_time: Some(Duration::ZERO),
                ..AttemptCgroupSample::default()
            },
        );
        probe.set_cpu_pool(CpuPoolSample {
            usage_usec: Some(0),
            psi_total_usec: Some(0),
        });
        sampler.sample_cpu(t(0));
        probe.set_attempt_cgroup(
            Path::new("/cg/normal"),
            AttemptCgroupSample {
                cpu_time: Some(Duration::from_secs(6)),
                ..AttemptCgroupSample::default()
            },
        );
        probe.set_cpu_pool(CpuPoolSample {
            usage_usec: Some(6_000_000),
            psi_total_usec: Some(0),
        });
        sampler.sample_cpu(t(1_000));
        let load = registry.cpu_load().expect("load");
        assert_eq!(load.non_guaranteed_observed_cpu_millicores, 6_000);
        assert_eq!(load.observed_cpu_millicores, 6_000);
        assert_eq!(load.reclaimable_cpu_millicores, expected_reclaimable);
        Ok(())
    }

    #[test]
    fn inflight_reports_only_material_increases() -> Result<(), Box<dyn std::error::Error>> {
        let probe = FakeProbe::default();
        let mut sampler = WorkerSampler::new(base_config(), probe.clone());
        let registry = sampler.registry();
        let attempt = AttemptId::try_new("live-attempt")?;
        let (kill, _receiver) = kill_channel();
        let _guard = registry.register(AttemptRegistration {
            attempt: attempt.clone(),
            attempt_dir: PathBuf::from("/work/live"),
            side_channel_dir: PathBuf::from("/side/live"),
            reserved_cpu_millicores: 1_000,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 1_000,
            reserved_disk_bytes: 0,
            kill,
        });
        probe.set_cgroup_path(Path::new("/side/live"), PathBuf::from("/cg/live"));
        probe.set_attempt_cgroup(
            Path::new("/cg/live"),
            AttemptCgroupSample {
                current_memory_bytes: Some(1_000),
                cpu_time: Some(Duration::ZERO),
                ..AttemptCgroupSample::default()
            },
        );
        sampler.sample_cpu(t(0));
        assert!(registry.inflight_updates().is_empty());
        probe.set_attempt_cgroup(
            Path::new("/cg/live"),
            AttemptCgroupSample {
                current_memory_bytes: Some(1_300),
                cpu_time: Some(Duration::from_secs(2)),
                ..AttemptCgroupSample::default()
            },
        );
        sampler.sample_cpu(t(1_000));
        let updates = registry.inflight_updates();
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].attempt, attempt.as_str());
        assert_eq!(updates[0].observed_cpu_millicores, 0);
        assert_eq!(updates[0].working_set_memory_bytes, 1_300);
        assert!(registry.inflight_updates().is_empty());
        Ok(())
    }

    /// Runs one attempt through `(ms, cumulative cpu ms)` readings and returns its final usage.
    fn window_quantile_after(readings: &[(u64, u64)]) -> Option<u64> {
        window_quantile_at(95, readings)
    }

    /// [`window_quantile_after`] with `[actions.cpu] window_quantile` set to `quantile`.
    fn window_quantile_at(quantile: u8, readings: &[(u64, u64)]) -> Option<u64> {
        let probe = FakeProbe::default();
        let config = SamplingConfig {
            cpu: CpuTuning {
                window_quantile: Percent::from_percent(quantile),
                ..CpuTuning::default()
            },
            ..base_config()
        };
        let mut sampler = WorkerSampler::new(config, probe.clone());
        let registry = sampler.registry();
        let (kill, _receiver) = kill_channel();
        let guard = registry.register(AttemptRegistration {
            attempt: AttemptId::try_new("windowed").expect("attempt id"),
            attempt_dir: PathBuf::from("/work/windowed"),
            side_channel_dir: PathBuf::from("/side/windowed"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 0,
            reserved_disk_bytes: 0,
            kill,
        });
        probe.set_cgroup_path(Path::new("/side/windowed"), PathBuf::from("/cg/windowed"));
        for &(ms, cpu_ms) in readings {
            probe.set_attempt_cgroup(
                Path::new("/cg/windowed"),
                AttemptCgroupSample {
                    cpu_time: Some(Duration::from_millis(cpu_ms)),
                    ..AttemptCgroupSample::default()
                },
            );
            sampler.sample_cpu(t(ms));
        }
        guard.finish().window_quantile_cpu_millicores
    }

    #[test]
    fn window_quantile_dilutes_a_one_second_burst_inside_a_long_attempt() {
        // 500m for 60 s with a 15-core burst during the 30th second.
        let mut cpu_ms = 0;
        let readings: Vec<(u64, u64)> = (0..=60)
            .map(|second| {
                cpu_ms += if second == 0 {
                    0
                } else if second == 30 {
                    15_500
                } else {
                    500
                };
                (second * 1_000, cpu_ms)
            })
            .collect();
        // Any 10 s window holding the burst second burns 15500 + 9 * 500 ms of CPU.
        assert_eq!(window_quantile_after(&readings), Some(2_000));
    }

    #[test]
    fn window_quantile_reports_sustained_use_after_a_quiet_start() {
        // Idle for 5 s, then 8 cores for 15 s.
        let readings: Vec<(u64, u64)> = (0..=20_u64)
            .map(|second| (second * 1_000, second.saturating_sub(5) * 8_000))
            .collect();
        let peak = window_quantile_after(&readings).expect("window quantile");
        assert!(
            (7_600..=8_400).contains(&peak),
            "sustained 8 cores must report about 8000, got {peak}"
        );
    }

    #[test]
    fn window_quantile_is_absent_for_an_attempt_shorter_than_the_window() {
        // The final second burned 3 cores, but the run's whole-run mean is 2 cores and the
        // scheduler learns that mean: no window mean exists before one full window has elapsed.
        let peak = window_quantile_after(&[(0, 0), (1_000, 3_000), (2_000, 4_000)]);
        assert_eq!(peak, None);
    }

    /// `seconds` of cumulative readings at `baseline` millicores, with `bursts` as
    /// `(second, millicores)` overrides.
    fn readings_with_bursts(
        seconds: u64,
        baseline: u64,
        bursts: impl IntoIterator<Item = (u64, u64)>,
    ) -> Vec<(u64, u64)> {
        let bursts: std::collections::HashMap<u64, u64> = bursts.into_iter().collect();
        let mut cpu_ms = 0;
        (0..=seconds)
            .map(|second| {
                if second > 0 {
                    cpu_ms += bursts.get(&second).copied().unwrap_or(baseline);
                }
                (second * 1_000, cpu_ms)
            })
            .collect()
    }

    /// A 1010 s attempt that burns `baseline` millicores except for `burst_seconds` at 12 cores
    /// starting at second 101. It has 1001 full 10 s windows, and the burst alters
    /// `burst_seconds + 9` of them, of which `burst_seconds - 9` are entirely burst.
    fn bursty_quantile(quantile: u8, baseline: u64, burst_seconds: u64) -> Option<u64> {
        let burst = (101..101 + burst_seconds).map(|second| (second, 12_000));
        window_quantile_at(quantile, &readings_with_bursts(1_010, baseline, burst))
    }

    #[test]
    fn a_burst_in_four_percent_of_windows_learns_the_baseline() {
        // 31 burst seconds alter 40 of 1001 windows (4.0%), below the 5% the quantile leaves out.
        let learned = bursty_quantile(95, 2_000, 31).expect("window quantile");
        assert!(
            (2_000..=2_400).contains(&learned),
            "a 2-core baseline must be learned, got {learned}"
        );
    }

    #[test]
    fn a_steady_profile_learns_its_load() {
        assert_eq!(bursty_quantile(95, 8_000, 0), Some(8_000));
    }

    #[test]
    fn a_burst_in_ten_percent_of_windows_learns_the_burst() {
        // 91 burst seconds alter 100 of 1001 windows and fill 82 completely (8.2%), above 5%.
        assert_eq!(bursty_quantile(95, 2_000, 91), Some(12_000));
    }

    #[test]
    fn the_configured_quantile_decides_what_a_burst_costs() {
        // 61 burst seconds alter 70 windows (7.0%) and fill 52 entirely (5.2%): the 95th
        // percentile lands in the burst, the 90th still in the baseline.
        assert_eq!(bursty_quantile(95, 2_000, 61), Some(12_000));
        let ninetieth = bursty_quantile(90, 2_000, 61).expect("window quantile");
        assert!(
            (2_000..=2_400).contains(&ninetieth),
            "a quantile of 90 must leave the burst out, got {ninetieth}"
        );
    }

    #[test]
    fn a_single_window_is_its_own_quantile() {
        assert_eq!(
            window_quantile_after(&readings_with_bursts(10, 2_000, [])),
            Some(2_000)
        );
    }

    #[test]
    fn the_quantile_excludes_exactly_one_window_of_twenty() {
        // The last second lifts only the final window to 3,000m. Of 20 windows the nearest rank
        // of 95% is the 19th, which leaves it out; of 19 windows it is the 19th, which is it.
        let twenty = window_quantile_after(&readings_with_bursts(29, 2_000, [(29, 12_000)]));
        let nineteen = window_quantile_after(&readings_with_bursts(28, 2_000, [(28, 12_000)]));
        assert_eq!(twenty, Some(2_180), "the bucket midpoint of the baseline");
        assert_eq!(nineteen, Some(3_000));
    }

    #[test]
    fn the_reported_value_is_the_bucket_midpoint_below_the_maximum() {
        // Windows between 4,900m and 5,500m all fall in the [4756, 5656) bucket. Its geometric
        // midpoint is 5,186m: not the maximum (5,500m), the upper edge (5,656m), the arithmetic
        // midpoint (5,206m) or the baseline (4,900m).
        let burst = (101..=120).map(|second| (second, 5_500));
        let readings = readings_with_bursts(1_010, 4_900, burst);
        assert_eq!(window_quantile_after(&readings), Some(5_186));
    }

    /// Runs one attempt through `(ms, cumulative cpu ms)` readings, asking for the in-flight
    /// report after each one, and returns the CPU reported at each second it reported.
    fn inflight_cpu_reports(readings: &[(u64, u64)]) -> Vec<(u64, u64)> {
        let probe = FakeProbe::default();
        let mut sampler = WorkerSampler::new(base_config(), probe.clone());
        let registry = sampler.registry();
        let (kill, _receiver) = kill_channel();
        let _guard = registry.register(AttemptRegistration {
            attempt: AttemptId::try_new("inflight").expect("attempt id"),
            attempt_dir: PathBuf::from("/work/inflight"),
            side_channel_dir: PathBuf::from("/side/inflight"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 0,
            reserved_disk_bytes: 0,
            kill,
        });
        probe.set_cgroup_path(Path::new("/side/inflight"), PathBuf::from("/cg/inflight"));
        let mut reports = Vec::new();
        for &(ms, cpu_ms) in readings {
            probe.set_attempt_cgroup(
                Path::new("/cg/inflight"),
                AttemptCgroupSample {
                    cpu_time: Some(Duration::from_millis(cpu_ms)),
                    ..AttemptCgroupSample::default()
                },
            );
            sampler.sample_cpu(t(ms));
            for update in registry.inflight_updates() {
                reports.push((ms / 1_000, update.observed_cpu_millicores));
            }
        }
        reports
    }

    #[test]
    fn inflight_cpu_waits_until_the_quantile_can_exclude_a_window() {
        // A 15-core second at second 1 lifts only the first window, at second 10, to 3,300m.
        // With 19 windows the 95th percentile still is that maximum; with 20 it is not.
        let reports = inflight_cpu_reports(&readings_with_bursts(29, 2_000, [(1, 15_000)]));
        assert_eq!(
            reports.len(),
            1,
            "nothing may be reported before 20 windows, got {reports:?}"
        );
        let (second, cpu) = reports[0];
        assert_eq!(second, 29, "reported on the 20th window");
        assert!(
            (2_000..=2_400).contains(&cpu),
            "the baseline, not the 3,300m burst window, must be reported, got {cpu}"
        );
    }

    #[test]
    fn inflight_cpu_follows_the_estimate_down() {
        // 40 s at 8 cores, then 2 cores: the quantile falls once the busy windows are under 5%.
        let busy = (1..=40).map(|second| (second, 8_000));
        let reports = inflight_cpu_reports(&readings_with_bursts(1_000, 2_000, busy));
        let highest = reports.iter().map(|&(_, cpu)| cpu).max().expect("reports");
        let last = reports.last().expect("reports").1;
        assert!(
            last < highest,
            "a lower estimate must be reported after a higher one, got {reports:?}"
        );
    }

    #[test]
    fn window_quantile_ignores_a_burst_at_the_start_of_the_attempt() {
        // 15 cores in the first second, then 500m: the burst is diluted once the window fills.
        let readings: Vec<(u64, u64)> = (0..=60_u64)
            .map(|second| {
                (
                    second * 1_000,
                    if second == 0 {
                        0
                    } else {
                        14_500 + second * 500
                    },
                )
            })
            .collect();
        let peak = window_quantile_after(&readings).expect("window quantile");
        assert!(peak <= 2_000, "start burst must be diluted, got {peak}");
    }

    #[test]
    fn window_quantile_stays_bounded_over_a_one_hour_attempt() {
        let probe = FakeProbe::default();
        let mut sampler = WorkerSampler::new(base_config(), probe.clone());
        let registry = sampler.registry();
        let (kill, _receiver) = kill_channel();
        let _guard = registry.register(AttemptRegistration {
            attempt: AttemptId::try_new("hour").expect("attempt id"),
            attempt_dir: PathBuf::from("/work/hour"),
            side_channel_dir: PathBuf::from("/side/hour"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 0,
            reserved_disk_bytes: 0,
            kill,
        });
        probe.set_cgroup_path(Path::new("/side/hour"), PathBuf::from("/cg/hour"));
        let capacity = registry.state.lock().attempts[0].cpu_window.capacity();
        for second in 0..=3_600_u64 {
            probe.set_attempt_cgroup(
                Path::new("/cg/hour"),
                AttemptCgroupSample {
                    cpu_time: Some(Duration::from_secs(second)),
                    ..AttemptCgroupSample::default()
                },
            );
            sampler.sample_cpu(t(second * 1_000));
            let state = registry.state.lock();
            let window = &state.attempts[0].cpu_window;
            assert!(window.len() <= capacity, "ring grew past {capacity}");
            assert_eq!(window.capacity(), capacity, "ring reallocated");
        }
    }

    #[test]
    fn memory_psi_pressure_kills_greatest_excess_victim_and_honors_quiescence()
    -> Result<(), Box<dyn std::error::Error>> {
        let probe = FakeProbe::default();
        let mut sampler = WorkerSampler::new(base_config(), probe.clone());
        let registry = sampler.registry();

        let a1 = AttemptId::try_new("attempt-1")?;
        let a2 = AttemptId::try_new("attempt-2")?;
        let (tx1, rx1) = kill_channel();
        let (tx2, rx2) = kill_channel();

        let _g1 = registry.register(AttemptRegistration {
            attempt: a1.clone(),
            attempt_dir: PathBuf::from("/work/attempt-1"),
            side_channel_dir: PathBuf::from("/work/.side_channels/attempt-1"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 500_000,
            reserved_disk_bytes: 0,
            kill: tx1,
        });
        let g2 = registry.register(AttemptRegistration {
            attempt: a2.clone(),
            attempt_dir: PathBuf::from("/work/attempt-2"),
            side_channel_dir: PathBuf::from("/work/.side_channels/attempt-2"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 100_000,
            reserved_disk_bytes: 0,
            kill: tx2,
        });

        // a1 uses 400k (under its 500k reservation); a2 uses 250k (150k over its 100k reservation).
        probe.set_cgroup_path(
            Path::new("/work/.side_channels/attempt-1"),
            PathBuf::from("/cg/a1"),
        );
        probe.set_cgroup_path(
            Path::new("/work/.side_channels/attempt-2"),
            PathBuf::from("/cg/a2"),
        );
        probe.set_attempt_cgroup(
            Path::new("/cg/a1"),
            AttemptCgroupSample {
                current_memory_bytes: Some(400_000),
                working_set_memory_bytes: None,
                peak_memory_bytes: Some(420_000),
                cpu_time: Some(Duration::from_millis(50)),
                cpu_psi_total_usec: None,
                oom_kills: 0,
            },
        );
        probe.set_attempt_cgroup(
            Path::new("/cg/a2"),
            AttemptCgroupSample {
                current_memory_bytes: Some(250_000),
                working_set_memory_bytes: None,
                peak_memory_bytes: Some(260_000),
                cpu_time: Some(Duration::from_millis(80)),
                cpu_psi_total_usec: None,
                oom_kills: 0,
            },
        );

        let reserve = base_config().memory.reserve.get().get();
        // Sustained 20% PSI stall with available < reserve over 200ms.
        probe.set_memory_pool(MemoryPoolSample {
            psi_total_us: Some(1_000),
            available_bytes: Some(reserve - 1),
        });
        assert_eq!(sampler.poll_memory_pressure(t(0)), None);
        probe.set_memory_pool(MemoryPoolSample {
            psi_total_us: Some(21_000),
            available_bytes: Some(reserve - 1),
        });
        assert_eq!(sampler.poll_memory_pressure(t(100)), None);
        probe.set_memory_pool(MemoryPoolSample {
            psi_total_us: Some(41_000),
            available_bytes: Some(reserve - 1),
        });
        let victim = sampler.poll_memory_pressure(t(200));
        assert_eq!(victim, Some(a2.clone()));
        assert_eq!(rx2.reason(), Some(KillReason::Memory));
        assert_eq!(rx1.reason(), None);
        assert!(!registry.is_quiescence_settled());

        // While a2 has not exited, further pressure does not kill a1 (quiescence gate).
        for step in 3..=6 {
            probe.set_memory_pool(MemoryPoolSample {
                psi_total_us: Some(41_000 + step * 20_000),
                available_bytes: Some(reserve - 1),
            });
            assert_eq!(sampler.poll_memory_pressure(t(step * 100)), None);
        }
        assert_eq!(rx1.reason(), None);

        // Once a2 finishes, usage is captured and quiescence settles.
        let usage = g2.finish();
        assert!(usage.sampled);
        assert_eq!(usage.peak_memory_bytes, Some(250_000));
        assert_eq!(usage.cpu_time, Some(Duration::from_millis(80)));
        assert!(registry.is_quiescence_settled());
        Ok(())
    }

    #[test]
    fn a_cache_heavy_attempt_is_not_the_pressure_victim_ahead_of_one_whose_anonymous_memory_grew()
    -> Result<(), Box<dyn std::error::Error>> {
        let probe = FakeProbe::default();
        let mut sampler = WorkerSampler::new(base_config(), probe.clone());
        let registry = sampler.registry();

        let cache_heavy = AttemptId::try_new("cache-heavy")?;
        let anon_grew = AttemptId::try_new("anon-grew")?;
        let (tx_cache, rx_cache) = kill_channel();
        let (tx_anon, rx_anon) = kill_channel();
        let _cache_guard = registry.register(AttemptRegistration {
            attempt: cache_heavy.clone(),
            attempt_dir: PathBuf::from("/work/cache-heavy"),
            side_channel_dir: PathBuf::from("/work/.side_channels/cache-heavy"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 500_000,
            reserved_disk_bytes: 0,
            kill: tx_cache,
        });
        let _anon_guard = registry.register(AttemptRegistration {
            attempt: anon_grew.clone(),
            attempt_dir: PathBuf::from("/work/anon-grew"),
            side_channel_dir: PathBuf::from("/work/.side_channels/anon-grew"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 500_000,
            reserved_disk_bytes: 0,
            kill: tx_anon,
        });

        probe.set_cgroup_path(
            Path::new("/work/.side_channels/cache-heavy"),
            PathBuf::from("/cg/cache-heavy"),
        );
        probe.set_cgroup_path(
            Path::new("/work/.side_channels/anon-grew"),
            PathBuf::from("/cg/anon-grew"),
        );
        // Eight times the reservation, all of it reclaimable page cache: the working set stays
        // within the reservation.
        probe.set_attempt_cgroup(
            Path::new("/cg/cache-heavy"),
            AttemptCgroupSample {
                current_memory_bytes: Some(4_000_000),
                working_set_memory_bytes: Some(100_000),
                peak_memory_bytes: None,
                cpu_time: Some(Duration::from_millis(10)),
                cpu_psi_total_usec: None,
                oom_kills: 0,
            },
        );
        // Anonymous memory grew past the reservation.
        probe.set_attempt_cgroup(
            Path::new("/cg/anon-grew"),
            AttemptCgroupSample {
                current_memory_bytes: Some(600_000),
                working_set_memory_bytes: Some(600_000),
                peak_memory_bytes: None,
                cpu_time: Some(Duration::from_millis(10)),
                cpu_psi_total_usec: None,
                oom_kills: 0,
            },
        );

        let reserve = base_config().memory.reserve.get().get();
        probe.set_memory_pool(MemoryPoolSample {
            psi_total_us: Some(1_000),
            available_bytes: Some(reserve - 1),
        });
        assert_eq!(sampler.poll_memory_pressure(t(0)), None);
        probe.set_memory_pool(MemoryPoolSample {
            psi_total_us: Some(21_000),
            available_bytes: Some(reserve - 1),
        });
        assert_eq!(sampler.poll_memory_pressure(t(100)), None);
        probe.set_memory_pool(MemoryPoolSample {
            psi_total_us: Some(41_000),
            available_bytes: Some(reserve - 1),
        });
        let victim = sampler.poll_memory_pressure(t(200));
        assert_eq!(
            victim,
            Some(anon_grew),
            "the attempt whose anonymous memory grew is the victim, not the page-cache one"
        );
        assert_eq!(rx_anon.reason(), Some(KillReason::Memory));
        assert_eq!(rx_cache.reason(), None);
        Ok(())
    }

    #[test]
    fn soft_ceiling_ignores_page_cache_and_kills_on_working_set_breach()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut config = base_config();
        config.memory.enforcement = MemoryEnforcement::Soft;
        config.memory.soft_samples = NonZeroU32::MIN;
        let probe = FakeProbe::default();
        let sampler = WorkerSampler::new(config, probe.clone());
        let registry = sampler.registry();

        let attempt = AttemptId::try_new("soft-cache")?;
        let (tx, rx) = kill_channel();
        let _guard = registry.register(AttemptRegistration {
            attempt: attempt.clone(),
            attempt_dir: PathBuf::from("/work/soft-cache"),
            side_channel_dir: PathBuf::from("/work/.side_channels/soft-cache"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 100_000,
            reserved_disk_bytes: 0,
            kill: tx,
        });
        probe.set_cgroup_path(
            Path::new("/work/.side_channels/soft-cache"),
            PathBuf::from("/cg/soft-cache"),
        );

        // Soft ceiling is 100_000 * 120% = 120_000. memory.current is above it, the working set
        // is not, and 150_000 stays under the 200% immediate-kill spike.
        probe.set_attempt_cgroup(
            Path::new("/cg/soft-cache"),
            AttemptCgroupSample {
                current_memory_bytes: Some(150_000),
                working_set_memory_bytes: Some(50_000),
                peak_memory_bytes: None,
                cpu_time: None,
                cpu_psi_total_usec: None,
                oom_kills: 0,
            },
        );
        for _ in 0..3 {
            assert!(sampler.sample_memory_attempts().is_empty());
        }
        assert_eq!(rx.reason(), None);

        probe.set_attempt_cgroup(
            Path::new("/cg/soft-cache"),
            AttemptCgroupSample {
                current_memory_bytes: Some(150_000),
                working_set_memory_bytes: Some(130_000),
                peak_memory_bytes: None,
                cpu_time: None,
                cpu_psi_total_usec: None,
                oom_kills: 0,
            },
        );
        assert_eq!(sampler.sample_memory_attempts(), vec![attempt]);
        assert_eq!(rx.reason(), Some(KillReason::Memory));
        Ok(())
    }

    #[test]
    fn soft_ceiling_falls_back_to_memory_current_without_a_working_set()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut config = base_config();
        config.memory.enforcement = MemoryEnforcement::Soft;
        config.memory.soft_samples = NonZeroU32::MIN;
        let probe = FakeProbe::default();
        let sampler = WorkerSampler::new(config, probe.clone());
        let registry = sampler.registry();

        let attempt = AttemptId::try_new("soft-no-ws")?;
        let (tx, rx) = kill_channel();
        let _guard = registry.register(AttemptRegistration {
            attempt: attempt.clone(),
            attempt_dir: PathBuf::from("/work/soft-no-ws"),
            side_channel_dir: PathBuf::from("/work/.side_channels/soft-no-ws"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 100_000,
            reserved_disk_bytes: 0,
            kill: tx,
        });
        probe.set_cgroup_path(
            Path::new("/work/.side_channels/soft-no-ws"),
            PathBuf::from("/cg/soft-no-ws"),
        );
        probe.set_attempt_cgroup(
            Path::new("/cg/soft-no-ws"),
            AttemptCgroupSample {
                current_memory_bytes: Some(150_000),
                working_set_memory_bytes: None,
                peak_memory_bytes: None,
                cpu_time: None,
                cpu_psi_total_usec: None,
                oom_kills: 0,
            },
        );
        assert_eq!(sampler.sample_memory_attempts(), vec![attempt]);
        assert_eq!(rx.reason(), Some(KillReason::Memory));
        Ok(())
    }

    #[test]
    fn disk_pressure_honors_graveyard_credit_emergency_floor_and_quiescence()
    -> Result<(), Box<dyn std::error::Error>> {
        let probe = FakeProbe::default();
        let mut sampler = WorkerSampler::new(base_config(), probe.clone());
        let registry = sampler.registry();

        let a1 = AttemptId::try_new("disk-small")?;
        let a2 = AttemptId::try_new("disk-big")?;
        let (tx1, rx1) = kill_channel();
        let (tx2, rx2) = kill_channel();

        let _g1 = registry.register(AttemptRegistration {
            attempt: a1.clone(),
            attempt_dir: PathBuf::from("/work/disk-small"),
            side_channel_dir: PathBuf::from("/work/.side_channels/disk-small"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 0,
            reserved_disk_bytes: 500,
            kill: tx1,
        });
        let g2 = registry.register(AttemptRegistration {
            attempt: a2.clone(),
            attempt_dir: PathBuf::from("/work/disk-big"),
            side_channel_dir: PathBuf::from("/work/.side_channels/disk-big"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 0,
            reserved_disk_bytes: 500,
            kill: tx2,
        });
        probe.set_attempt_disk(Path::new("/work/disk-small"), 400);
        probe.set_attempt_disk(Path::new("/work/disk-big"), 900);

        // 3% raw free + 4% graveyard credit = 7% > 5% threshold -> healthy, no kill.
        probe.set_disk_space(Some(DiskSample {
            free_bytes: 3_000,
            total_bytes: 100_000,
            graveyard_pending_bytes: 4_000,
        }));
        assert_eq!(sampler.poll_disk_pressure(t(0)), None);
        assert_eq!(sampler.poll_disk_pressure(t(300)), None);

        // Below 2% raw free floor: even huge graveyard credit cannot mask disk pressure!
        probe.set_disk_space(Some(DiskSample {
            free_bytes: 1_500,
            total_bytes: 100_000,
            graveyard_pending_bytes: 50_000,
        }));
        assert_eq!(sampler.poll_disk_pressure(t(400)), None);
        assert_eq!(sampler.poll_disk_pressure(t(500)), None);
        let victim = sampler.poll_disk_pressure(t(600));
        assert_eq!(victim, Some(a2.clone()));
        assert_eq!(rx2.reason(), Some(KillReason::DiskPressure));
        assert_eq!(rx1.reason(), None);

        // Disk pressure quiescence waits for BOTH attempt exit AND graveyard processing.
        let usage = g2.finish();
        assert_eq!(usage.peak_disk_bytes, Some(900));
        assert!(!registry.is_quiescence_settled());
        registry.on_graveyard_processed(&a2);
        assert!(registry.is_quiescence_settled());
        Ok(())
    }

    #[test]
    fn unavailable_pss_never_triggers_false_soft_memory_kill()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut config = base_config();
        config.memory.enforcement = MemoryEnforcement::Soft;
        config.memory.soft_samples = NonZeroU32::MIN;
        config.memory_pool = None;
        let sampler = WorkerSampler::new(config, FakeProbe::default());
        let registry = sampler.registry();
        let attempt = AttemptId::try_new("unavailable-pss")?;
        let (tx, rx) = kill_channel();
        let _guard = registry.register(AttemptRegistration {
            attempt: attempt.clone(),
            attempt_dir: PathBuf::from("/work/unavailable-pss"),
            side_channel_dir: PathBuf::from("/work/.side_channels/unavailable-pss"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 1,
            reserved_disk_bytes: 0,
            kill: tx,
        });
        registry.set_pgid(&attempt, 42);
        for _ in 0..3 {
            assert!(sampler.sample_memory_attempts().is_empty());
            assert_eq!(rx.reason(), None);
        }
        Ok(())
    }

    #[test]
    fn soft_disk_ceiling_kills_with_disk_limit() -> Result<(), Box<dyn std::error::Error>> {
        let probe = FakeProbe::default();
        let mut config = base_config();
        config.disk.enforcement = DiskEnforcement::Soft;
        config.disk.headroom_percent = HeadroomPercent::from_percent(20);
        config.disk.soft_samples = NonZeroU32::MIN;
        let sampler = WorkerSampler::new(config, probe.clone());
        let registry = sampler.registry();

        let attempt = AttemptId::try_new("soft-disk")?;
        let (tx, rx) = kill_channel();
        let guard = registry.register(AttemptRegistration {
            attempt: attempt.clone(),
            attempt_dir: PathBuf::from("/work/soft-disk"),
            side_channel_dir: PathBuf::from("/work/.side_channels/soft-disk"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 0,
            reserved_disk_bytes: 1_000,
            kill: tx,
        });

        // Soft ceiling is 1_000 * 120% = 1_200.
        probe.set_attempt_disk(Path::new("/work/soft-disk"), 1_200);
        assert!(sampler.sample_disk_attempts().is_empty());
        assert_eq!(rx.reason(), None);

        probe.set_attempt_disk(Path::new("/work/soft-disk"), 1_201);
        assert_eq!(sampler.sample_disk_attempts(), vec![attempt]);
        assert_eq!(rx.reason(), Some(KillReason::DiskLimit));
        let usage = guard.finish();
        assert_eq!(usage.peak_disk_bytes, Some(1_201));
        assert!(usage.sampled);
        Ok(())
    }

    #[test]
    fn system_probe_reads_real_cgroup_files_and_graveyard_credit()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let cgroup = dir.path().join("cg");
        std::fs::create_dir_all(&cgroup)?;
        std::fs::write(cgroup.join("memory.current"), "4096\n")?;
        std::fs::write(cgroup.join("memory.peak"), "8192\n")?;
        std::fs::write(
            cgroup.join("memory.stat"),
            "anon 512\nshmem 128\nactive_file 128\ninactive_file 3328\n",
        )?;
        std::fs::write(
            cgroup.join("cpu.stat"),
            "usage_usec 123456\nuser_usec 100\n",
        )?;
        std::fs::write(cgroup.join("memory.events"), "low 0\noom_kill 2\n")?;
        std::fs::write(
            cgroup.join("memory.pressure"),
            "some avg10=1.00 avg60=0.00 avg300=0.00 total=98765\n",
        )?;
        std::fs::write(cgroup.join("memory.max"), "10000\n")?;
        std::fs::write(cgroup.join("memory.high"), "max\n")?;

        let side_channel = dir.path().join("sc");
        std::fs::create_dir_all(&side_channel)?;
        std::fs::write(
            side_channel.join(REPORT_CGROUP_FILE),
            cgroup.as_os_str().as_bytes(),
        )?;

        let graveyard = Arc::new(GraveyardPending::new());
        let reclaimable = graveyard.enqueue(10_000, 3_500);
        assert_eq!(reclaimable, 6_500);
        assert_eq!(graveyard.pending_bytes(), 6_500);

        let probe = SystemProbe::new(Arc::clone(&graveyard));
        assert_eq!(
            probe.read_attempt_cgroup_path(&side_channel),
            Some(cgroup.clone())
        );

        let cg_sample = probe.read_attempt_cgroup(&cgroup);
        assert_eq!(cg_sample.current_memory_bytes, Some(4096));
        assert_eq!(cg_sample.peak_memory_bytes, Some(8192));
        assert_eq!(cg_sample.cpu_time, Some(Duration::from_micros(123_456)));
        assert_eq!(cg_sample.oom_kills, 2);

        let sampler = WorkerSampler::new(base_config(), probe.clone());
        let registry = sampler.registry();
        let (kill, _receiver) = kill_channel();
        let guard = registry.register(AttemptRegistration {
            attempt: AttemptId::try_new("working-set")?,
            attempt_dir: dir.path().to_path_buf(),
            side_channel_dir: side_channel.clone(),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 10_000,
            reserved_disk_bytes: 0,
            kill,
        });
        assert!(sampler.sample_memory_attempts().is_empty());
        assert_eq!(guard.finish().peak_memory_bytes, Some(768));

        std::fs::write(cgroup.join("memory.stat"), "inactive_file 1024\n")?;
        assert_eq!(
            probe.read_attempt_cgroup(&cgroup).working_set_memory_bytes,
            Some(3072)
        );
        std::fs::remove_file(cgroup.join("memory.stat"))?;
        assert_eq!(
            probe.read_attempt_cgroup(&cgroup).working_set_memory_bytes,
            Some(4096)
        );
        std::fs::write(cgroup.join("memory.current"), "0\n")?;
        let (kill, _receiver) = kill_channel();
        let short = registry.register(AttemptRegistration {
            attempt: AttemptId::try_new("short-attempt")?,
            attempt_dir: dir.path().to_path_buf(),
            side_channel_dir: side_channel.clone(),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 10_000,
            reserved_disk_bytes: 0,
            kill,
        });
        assert!(sampler.sample_memory_attempts().is_empty());
        assert_eq!(short.finish().peak_memory_bytes, Some(8192));
        std::fs::write(cgroup.join("memory.current"), "4096\n")?;

        let pool = probe.read_memory_pool(&cgroup);
        assert_eq!(pool.psi_total_us, Some(98_765));
        assert_eq!(pool.available_bytes, Some(10_000 - 4_096));

        let disk = probe.read_disk_space(dir.path()).expect("statvfs succeeds");
        assert!(disk.total_bytes > 0);
        assert_eq!(disk.graveyard_pending_bytes, 6_500);

        graveyard.complete(reclaimable);
        assert_eq!(graveyard.pending_bytes(), 0);
        Ok(())
    }

    #[test]
    fn pool_availability_counts_a_finite_memory_high_when_memory_max_is_absent()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("memory.current"), "4096\n")?;
        std::fs::write(dir.path().join("memory.high"), "9000\n")?;
        assert_eq!(
            read_memory_pool_sample(dir.path()).available_bytes,
            Some(9_000 - 4_096)
        );

        std::fs::write(dir.path().join("memory.max"), "6000\n")?;
        assert_eq!(
            read_memory_pool_sample(dir.path()).available_bytes,
            Some(6_000 - 4_096),
            "the smaller of memory.max and memory.high wins"
        );
        Ok(())
    }

    #[tokio::test]
    async fn sampler_run_loop_drives_periodic_sampling_and_stops_cleanly()
    -> Result<(), Box<dyn std::error::Error>> {
        let clock = Arc::new(TestClock::default());
        let probe = FakeProbe::default();
        let sampler = WorkerSampler::new(base_config(), probe.clone());
        let registry = sampler.registry();

        let attempt = AttemptId::try_new("loop-attempt")?;
        let (tx, _rx) = kill_channel();
        let guard = registry.register(AttemptRegistration {
            attempt: attempt.clone(),
            attempt_dir: PathBuf::from("/work/loop-attempt"),
            side_channel_dir: PathBuf::from("/work/.side_channels/loop-attempt"),
            reserved_cpu_millicores: 0,
            guaranteed: false,
            priority: None,
            reserved_memory_bytes: 1024,
            reserved_disk_bytes: 1024,
            kill: tx,
        });
        probe.set_cgroup_path(
            Path::new("/work/.side_channels/loop-attempt"),
            PathBuf::from("/cg/loop"),
        );
        probe.set_attempt_cgroup(
            Path::new("/cg/loop"),
            AttemptCgroupSample {
                current_memory_bytes: Some(777),
                working_set_memory_bytes: None,
                peak_memory_bytes: Some(888),
                cpu_time: Some(Duration::from_millis(12)),
                cpu_psi_total_usec: None,
                oom_kills: 0,
            },
        );
        probe.set_attempt_disk(Path::new("/work/loop-attempt"), 333);

        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let loop_clock = Arc::clone(&clock);
        let task = tokio::spawn(async move {
            sampler
                .run(loop_clock.as_ref(), async move {
                    let _ = stop_rx.await;
                })
                .await;
        });

        // Allow task to park on the first timer, then advance past sample_interval (100ms).
        tokio::task::yield_now().await;
        clock.advance(Duration::from_millis(150));
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        let _ = stop_tx.send(());
        task.await?;

        let usage = guard.finish();
        assert!(usage.sampled);
        assert_eq!(usage.peak_memory_bytes, Some(777));
        assert_eq!(usage.peak_disk_bytes, Some(333));
        assert_eq!(usage.cpu_time, Some(Duration::from_millis(12)));
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn wait_for_ready_file(path: &Path) -> Result<String, Box<dyn std::error::Error>> {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok(content) = std::fs::read_to_string(path)
                && !content.trim().is_empty()
            {
                return Ok(content);
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!("timed out waiting for {}", path.display()).into());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[cfg(target_os = "linux")]
    fn write_ready_atomic(path: &Path, body: &str) -> std::io::Result<()> {
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, body)?;
        std::fs::rename(tmp, path)
    }

    #[cfg(target_os = "linux")]
    #[ignore = "child helper for PSS and new-session memory accounting tests"]
    #[test]
    fn sampling_payload_helper() -> Result<(), Box<dyn std::error::Error>> {
        let Ok(mode) = std::env::var("GANG_SAMPLING_HELPER_MODE") else {
            return Ok(());
        };
        let ready = PathBuf::from(
            std::env::var_os("GANG_SAMPLING_READY").ok_or("missing GANG_SAMPLING_READY")?,
        );
        if mode == "new-session-wrapper" {
            let mut child = std::process::Command::new(std::env::current_exe()?)
                .args([
                    "--ignored",
                    "--exact",
                    "worker_sampling::tests::sampling_payload_helper",
                    "--nocapture",
                ])
                .env("GANG_SAMPLING_HELPER_MODE", "new-session-child")
                .env("GANG_SAMPLING_READY", &ready)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()?;
            let status = child.wait()?;
            assert!(status.success());
            return Ok(());
        }
        if mode == "new-session-child" {
            rustix::process::setsid().expect("setsid must succeed");
            let pid = rustix::process::getpid();
            assert_eq!(rustix::process::getsid(None), Ok(pid));
            let mut buf = vec![0x3C_u8; 20 * 1024 * 1024];
            for chunk in buf.chunks_mut(4096) {
                chunk[0] = 0x5A;
            }
            std::hint::black_box(&buf);
            write_ready_atomic(
                &ready,
                &format!("{} {}\n", pid.as_raw_nonzero(), pid.as_raw_nonzero()),
            )?;
            std::thread::sleep(Duration::from_secs(30));
            return Ok(());
        }
        if mode == "shared-parent" {
            let child_ready = ready.with_extension("child");
            let exe = std::env::current_exe()?;
            let mut child = std::process::Command::new(exe)
                .args([
                    "--ignored",
                    "--exact",
                    "worker_sampling::tests::sampling_payload_helper",
                    "--nocapture",
                ])
                .env("GANG_SAMPLING_HELPER_MODE", "shared-child")
                .env("GANG_SAMPLING_READY", &child_ready)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()?;
            let child_pid = wait_for_ready_file(&child_ready)?;
            write_ready_atomic(
                &ready,
                &format!("{} {}\n", std::process::id(), child_pid.trim()),
            )?;
            std::thread::sleep(Duration::from_secs(30));
            let _ = child.kill();
            let _ = child.wait();
            return Ok(());
        }
        if mode == "shared-child" {
            write_ready_atomic(&ready, &format!("{}\n", std::process::id()))?;
            std::thread::sleep(Duration::from_secs(30));
            return Ok(());
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn read_process_tree_bytes_uses_pss_without_double_counting_shared_pages()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::process::CommandExt as _;
        use std::process::{Command, Stdio};

        let dir = tempfile::tempdir()?;
        let ready = dir.path().join("shared.ready");
        let exe = std::env::current_exe()?;
        let mut child = Command::new(exe)
            .args([
                "--ignored",
                "--exact",
                "worker_sampling::tests::sampling_payload_helper",
                "--nocapture",
            ])
            .env("GANG_SAMPLING_HELPER_MODE", "shared-parent")
            .env("GANG_SAMPLING_READY", &ready)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()?;

        let content = wait_for_ready_file(&ready);
        let sample = content.as_ref().ok().and_then(|text| {
            let mut parts = text.split_whitespace();
            let parent: u32 = parts.next()?.parse().ok()?;
            let sub: u32 = parts.next()?.parse().ok()?;
            let tree_bytes = read_process_tree_bytes(parent, Some(parent))?;
            let rss = |pid: u32| {
                std::fs::read_to_string(format!("/proc/{pid}/status"))
                    .ok()
                    .and_then(|s| parse_memory_kib(&s, "VmRSS:"))
            };
            let summed_rss = rss(parent)?.saturating_add(rss(sub)?);
            let pss_readable = std::fs::read_to_string(format!("/proc/{parent}/smaps_rollup"))
                .ok()
                .and_then(|s| parse_memory_kib(&s, "Pss:"))
                .is_some();
            Some((tree_bytes, summed_rss, pss_readable))
        });

        let pgid = i32::try_from(child.id())?;
        if let Some(pid) = rustix::process::Pid::from_raw(pgid) {
            let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
        }
        let _ = child.wait();

        let _ = content?;
        let (tree_bytes, summed_rss, pss_readable) =
            sample.ok_or("expected memory measurement for parent+child tree")?;
        assert!(tree_bytes > 0);
        if pss_readable {
            assert!(
                tree_bytes < summed_rss,
                "PSS ({tree_bytes}) must stay strictly below summed VmRSS ({summed_rss}) for shared mappings"
            );
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn read_process_tree_bytes_measures_new_session_sandbox_payload()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::process::CommandExt as _;
        use std::process::{Command, Stdio};

        let dir = tempfile::tempdir()?;
        let ready = dir.path().join("session.ready");
        let exe = std::env::current_exe()?;
        let mut child = Command::new(exe)
            .args([
                "--ignored",
                "--exact",
                "worker_sampling::tests::sampling_payload_helper",
                "--nocapture",
            ])
            .env("GANG_SAMPLING_HELPER_MODE", "new-session-wrapper")
            .env("GANG_SAMPLING_READY", &ready)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()?;

        let wrapper_pgid = child.id();
        let ready_result = wait_for_ready_file(&ready);
        let parsed = ready_result.as_ref().ok().and_then(|text| {
            let mut parts = text.split_whitespace();
            Some((
                parts.next()?.parse::<u32>().ok()?,
                parts.next()?.parse::<u32>().ok()?,
            ))
        });
        let measured = parsed.and_then(|(pid, _)| read_process_tree_bytes(wrapper_pgid, Some(pid)));
        if let Some((pid, _)) =
            parsed.and_then(|(pid, sid)| i32::try_from(pid).ok().map(|pid| (pid, sid)))
            && let Some(pid) = rustix::process::Pid::from_raw(pid)
        {
            let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
        }
        if parsed.is_none() {
            let _ = child.kill();
        }
        let _ = child.wait();
        let _ = ready_result?;
        let (sandbox_pid, sandbox_session) = parsed.ok_or("invalid sandbox pid and sid")?;
        assert_eq!(sandbox_session, sandbox_pid);
        assert_ne!(sandbox_session, wrapper_pgid);
        let bytes = measured.ok_or("expected measurement for new-session sandbox payload")?;
        assert!(
            bytes >= 16 * 1024 * 1024,
            "expected >= 16 MiB for new-session payload, got {bytes} bytes"
        );
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unavailable_pss_does_not_fall_back_to_rss() -> Result<(), Box<dyn std::error::Error>> {
        let proc = tempfile::tempdir()?;
        let process = proc.path().join("42");
        std::fs::create_dir(&process)?;
        std::fs::write(process.join("stat"), "42 (payload) S 1 42 42 0")?;
        std::fs::write(process.join("status"), "VmRSS: 999999 kB\n")?;
        std::fs::write(process.join("smaps_rollup"), "Rss: 999999 kB\n")?;
        assert_eq!(read_process_tree_pss_from(proc.path(), 42, None), None);
        Ok(())
    }

    #[test]
    fn cpu_pressure_round_trips_present_zero_and_absent() -> Result<(), Box<dyn std::error::Error>>
    {
        let with_psi = tempfile::tempdir()?;
        std::fs::write(
            with_psi.path().join(CPU_PRESSURE_FILE),
            "some avg10=1.25 avg60=0.50 avg300=0.10 total=42000\n",
        )?;
        assert_eq!(
            read_cgroup_sample(with_psi.path()).cpu_psi_total_usec,
            Some(42_000)
        );

        let with_zero = tempfile::tempdir()?;
        std::fs::write(
            with_zero.path().join(CPU_PRESSURE_FILE),
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
        )?;
        assert_eq!(
            read_cgroup_sample(with_zero.path()).cpu_psi_total_usec,
            Some(0)
        );

        let without_psi = tempfile::tempdir()?;
        assert_eq!(
            read_cgroup_sample(without_psi.path()).cpu_psi_total_usec,
            None
        );

        let present = AttemptUsage {
            cpu_pressure: Some(Duration::from_millis(42)),
            ..AttemptUsage::default()
        };
        assert_eq!(
            present.to_proto().cpu_pressure,
            Some(prost_types::Duration {
                seconds: 0,
                nanos: 42_000_000,
            })
        );
        let zero = AttemptUsage {
            cpu_pressure: Some(Duration::ZERO),
            ..AttemptUsage::default()
        };
        assert_eq!(
            zero.to_proto().cpu_pressure,
            Some(prost_types::Duration {
                seconds: 0,
                nanos: 0,
            })
        );
        let absent = AttemptUsage::default();
        assert_eq!(absent.to_proto().cpu_pressure, None);
        Ok(())
    }
}
