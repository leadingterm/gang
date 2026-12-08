//! Action scheduling, history, and resource policy.

use std::num::{NonZeroU8, NonZeroU32, NonZeroUsize};
use std::time::Duration;

use gang_types::{
    BoundedBytes, BoundedDuration, EnvironmentName, HeadroomPercent, NANOS_PER_SECOND,
    NonZeroBytes, NonZeroDuration, Percent, WorkerReads,
};
use serde::{Deserialize, Deserializer, Serialize};

use crate::{ColdStartTuning, CpuTuning, DiskTuning, MemoryTuning};

const NANOS_PER_HOUR: u64 = 3_600 * NANOS_PER_SECOND;
const NANOS_PER_DAY: u64 = 86_400 * NANOS_PER_SECOND;
/// A positive whole number of days.
pub type HistoryWindow = BoundedDuration<NANOS_PER_DAY, 1, { u64::MAX / NANOS_PER_DAY }>;
/// A positive whole number of hours.
pub type HistoryHalfLife = BoundedDuration<NANOS_PER_HOUR, 1, { u64::MAX / NANOS_PER_HOUR }>;
/// Resource history budget in bytes, at least 1 MiB to cover fixed sketch storage.
pub type HistoryMemoryBudget = BoundedBytes<1, { 1 << 20 }, { u64::MAX }>;
/// A positive whole number of seconds.
pub type WholeSeconds = BoundedDuration<NANOS_PER_SECOND, 1, { u64::MAX / NANOS_PER_SECOND }>;

/// Limits and sample policy for the derived sibling CPU index.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct SiblingHistoryTuning(SiblingHistoryLimits);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct SiblingHistoryLimits {
    max_bytes: NonZeroBytes,
    max_cohorts: NonZeroUsize,
    min_targets: NonZeroU8,
    max_targets: NonZeroU8,
    percentile_cap: Percent,
}

impl Default for SiblingHistoryLimits {
    fn default() -> Self {
        Self {
            max_bytes: NonZeroBytes::mib(1),
            max_cohorts: NonZeroUsize::MIN.saturating_add(1023),
            min_targets: NonZeroU8::MIN.saturating_add(4),
            max_targets: NonZeroU8::MIN.saturating_add(15),
            percentile_cap: Percent::from_percent(80),
        }
    }
}

impl SiblingHistoryTuning {
    /// Ceiling on the index's share of the global resource history budget.
    #[must_use]
    pub const fn max_bytes(self) -> NonZeroBytes {
        self.0.max_bytes
    }

    /// Maximum number of package/mnemonic or mnemonic cohorts.
    #[must_use]
    pub const fn max_cohorts(self) -> NonZeroUsize {
        self.0.max_cohorts
    }

    /// Minimum number of distinct, measured sibling targets for a fallback.
    #[must_use]
    pub const fn min_targets(self) -> NonZeroU8 {
        self.0.min_targets
    }

    /// Maximum number of retained targets per cohort, at least `min_targets`.
    #[must_use]
    pub const fn max_targets(self) -> NonZeroU8 {
        self.0.max_targets
    }

    /// Upper percentile of the sibling distribution used for a fallback.
    #[must_use]
    pub const fn percentile_cap(self) -> Percent {
        self.0.percentile_cap
    }
}

impl<'de> Deserialize<'de> for SiblingHistoryTuning {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let limits = SiblingHistoryLimits::deserialize(deserializer)?;
        if limits.min_targets > limits.max_targets {
            return Err(serde::de::Error::custom(
                "min_targets must not exceed max_targets",
            ));
        }
        Ok(Self(limits))
    }
}

/// Aging policy for blocked queue heads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, WorkerReads)]
#[serde(deny_unknown_fields, default)]
#[worker_reads(
    controller = "read only by the scheduler's queue headroom holds (gang-scheduler/src/queue.rs:709)"
)]
pub struct HeadroomTuning {
    /// Minimum queue age for per-tier protection.
    pub wait: NonZeroDuration,
    /// Maximum speculative preemptions per action. Default: 1.
    pub max_backfill_preemptions: NonZeroU32,
    /// Minimum completed samples for an exact target's backfill p99. Default: 5.
    pub min_backfill_samples: NonZeroU32,
    /// Cleanup time after `actions.kill_grace`. Default: `15s`.
    pub backfill_cleanup_grace: NonZeroDuration,
    /// When ranking which worker a hold pins: how long past its learned mean a running attempt
    /// is still due now, and how much longer, at least, it is expected to run once it has outlived
    /// every learned tail bound. A hold that stays is re-planned at the latest this long past its
    /// worker's projected drain. Default: `60s`.
    ///
    /// Such a guess never fixes a backfill shadow. One minute absorbs completions that land a
    /// little after their mean, and keeps a worker whose overdue attempt may end any moment ahead
    /// of workers learned to drain minutes later.
    pub overdue_horizon: NonZeroDuration,
}

impl Default for HeadroomTuning {
    fn default() -> Self {
        Self {
            wait: NonZeroDuration::from_secs(30),
            max_backfill_preemptions: NonZeroU32::MIN,
            min_backfill_samples: NonZeroU32::MIN.saturating_add(4),
            backfill_cleanup_grace: NonZeroDuration::from_secs(15),
            overdue_horizon: NonZeroDuration::from_secs(60),
        }
    }
}

/// The interval of the sweep that logs operations still queued: whole seconds, from ten seconds
/// to one day.
pub type QueuedLogInterval = BoundedDuration<NANOS_PER_SECOND, 10, 86_400>;

/// Policy shared by action scheduling and worker enforcement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, WorkerReads)]
#[serde(deny_unknown_fields, default)]
pub struct ActionsConfig {
    /// Server-owned action-cache environment version. Default: `default/1` (existing warm cache).
    /// Bump only when action-visible software changes, never for security-only image rebuilds.
    #[worker_reads(worker)]
    pub environment: EnvironmentName,
    /// Percentage added to the selected CPU statistic and memory/disk peaks for learning,
    /// and to measured peaks for resource escalation. Default: 20.
    #[worker_reads(
        controller = "read only by the scheduler's learned reservations (gang-scheduler/src/learned.rs:39)"
    )]
    pub reservation_headroom_percent: HeadroomPercent,
    /// Percentile (1–100) of completed attempts' lifetime-average CPU used for reservations.
    /// Default: 50 (median).
    #[worker_reads(
        controller = "read only by the scheduler's CPU sketch (gang-scheduler/src/sketch.rs:1171)"
    )]
    pub cpu_reservation_percentile: Percent,
    /// History retention, in whole days, at least one day. Default: `7d`.
    #[worker_reads(
        controller = "read only by the scheduler's duration history (gang-scheduler/src/learned.rs:47)"
    )]
    pub history_window: HistoryWindow,
    /// Age at which a retained resource sample counts half as much as a fresh one, in positive
    /// whole hours. Default: `24h`.
    #[worker_reads(
        controller = "read only by the scheduler's resource sketches (gang-scheduler/src/sketch.rs:1318)"
    )]
    pub history_half_life: HistoryHalfLife,
    /// Maximum target/mnemonic duration-cache keys, at least one. Default: 65536.
    #[worker_reads(
        controller = "read only by the scheduler's duration history (gang-scheduler/src/learned.rs:47)"
    )]
    pub history_keys: NonZeroUsize,
    /// Total resource sketch memory budget, including the sibling index. Default: `512MiB`.
    #[worker_reads(
        controller = "read only by the scheduler's resource sketches (gang-scheduler/src/sketch.rs:952)"
    )]
    pub history_memory_budget: HistoryMemoryBudget,
    /// Memory and sampling limits for sibling CPU estimates.
    #[worker_reads(
        controller = "read only by the scheduler's sibling CPU index (gang-scheduler/src/sketch.rs:953)"
    )]
    pub history_siblings: SiblingHistoryTuning,
    /// History flush interval, nonzero whole milliseconds. Default: `30s`.
    #[worker_reads(
        controller = "read only by the server's history flush (gang-server/src/server.rs:631)"
    )]
    pub history_flush_interval: NonZeroDuration,
    /// Completed-operation retention, in whole seconds, subject to the memory budget. Default: `1h`.
    #[worker_reads(
        controller = "read only by the engine's operation retention (gang-engine/src/actor.rs:823)"
    )]
    pub retain_completed_for: WholeSeconds,
    /// How often the controller sweeps for operations that are still queued and have logged
    /// nothing for a whole interval, in whole seconds from `10s` to one day. An operation's first
    /// line comes one to two intervals after its last, because one sweep serves them all.
    /// Default: `5m`.
    #[worker_reads(
        controller = "read only by the engine's still-queued log sweep (gang-engine/src/actor.rs:862)"
    )]
    pub queued_log_interval: QueuedLogInterval,
    /// Byte ceiling for terminal operation results and diagnostics. Default: `384MiB`.
    #[worker_reads(
        controller = "read only by the engine's operation retention (gang-engine/src/actor.rs:822)"
    )]
    pub retained_operations_memory_budget: NonZeroBytes,
    /// Retryable worker completion failures allowed to requeue, at least one. Default: 3.
    #[worker_reads(
        controller = "read only by the engine's job retry limit (gang-engine/src/actor.rs:1832)"
    )]
    pub max_job_retries: NonZeroU32,
    /// Worker-loss retries, at least one. Default: 10.
    #[worker_reads(
        controller = "read only by the scheduler's worker-loss requeue (gang-scheduler/src/scheduler.rs:803)"
    )]
    pub max_worker_loss_retries: NonZeroU32,
    /// Action execution timeout in whole seconds, at least one second. Default: `20m`.
    #[worker_reads(worker)]
    pub timeout: WholeSeconds,
    /// Grace before forced termination, nonzero whole milliseconds. Default: `5s`.
    #[worker_reads(worker)]
    pub kill_grace: NonZeroDuration,
    /// CPU reclamation policy.
    #[worker_reads(nested)]
    pub cpu: CpuTuning,
    /// Memory policy; each setting uses its documented default when omitted.
    #[worker_reads(nested)]
    pub memory: MemoryTuning,
    /// Disk policy; each setting uses its documented default when omitted.
    #[worker_reads(nested)]
    pub disk: DiskTuning,
    /// Initial reservation for unmeasured actions; enabled by default.
    #[worker_reads(nested)]
    pub cold_start: ColdStartTuning,
    /// Bounded headroom holds for starved queue heads.
    #[worker_reads(nested)]
    pub headroom: HeadroomTuning,
}
impl ActionsConfig {
    /// Maximum ratio of `history_window` to `history_half_life`.
    ///
    /// At `31` half-lives, a sample at the edge of the retention window still weighs at least
    /// `2^32 >> 31 = 2` in fixed-point units, so no retained sample vanishes to zero before
    /// expiring from its half-window.
    pub const MAX_HISTORY_HALF_LIVES: u64 = 31;

    /// Whether `history_window` spans at most [`Self::MAX_HISTORY_HALF_LIVES`] half-lives.
    #[must_use]
    pub const fn history_window_in_range(&self) -> bool {
        (self.history_window.as_units() as u128) * 24
            <= (self.history_half_life.as_units() as u128) * (Self::MAX_HISTORY_HALF_LIVES as u128)
    }

    /// Total time from speculative preemption to fencing an unresponsive worker.
    #[must_use]
    pub fn backfill_cleanup_grace(&self) -> Duration {
        self.kill_grace
            .get()
            .saturating_add(self.headroom.backfill_cleanup_grace.get())
    }
}

impl Default for ActionsConfig {
    fn default() -> Self {
        Self {
            environment: EnvironmentName::default(),
            reservation_headroom_percent: HeadroomPercent::from_percent(20),
            cpu_reservation_percentile: Percent::from_percent(50),
            history_window: HistoryWindow::from_units(7),
            history_half_life: HistoryHalfLife::from_units(24),
            history_keys: NonZeroUsize::MIN.saturating_add(65_535),
            history_memory_budget: HistoryMemoryBudget::from_units(512 << 20),
            history_siblings: SiblingHistoryTuning::default(),
            history_flush_interval: NonZeroDuration::from_secs(30),
            retain_completed_for: WholeSeconds::from_units(3600),
            queued_log_interval: QueuedLogInterval::from_units(300),
            retained_operations_memory_budget: NonZeroBytes::mib(384),
            max_job_retries: NonZeroU32::MIN.saturating_add(2),
            max_worker_loss_retries: NonZeroU32::MIN.saturating_add(9),
            timeout: WholeSeconds::from_units(1200),
            kill_grace: NonZeroDuration::from_secs(5),
            cpu: CpuTuning::default(),
            memory: MemoryTuning::default(),
            disk: DiskTuning::default(),
            cold_start: ColdStartTuning::default(),
            headroom: HeadroomTuning::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gang_types::worker_paths;

    #[test]
    fn worker_reads_pin_the_actions_classification() {
        let mut paths = Vec::new();
        worker_paths("actions", ActionsConfig::FIELDS, &mut paths);
        paths.sort();
        assert_eq!(
            paths,
            [
                "actions.cpu.clear_psi_percent",
                "actions.cpu.clear_utilization_percent",
                "actions.cpu.decay_window",
                "actions.cpu.headroom_percent",
                "actions.cpu.inflight_report_delta_percent",
                "actions.cpu.sample_interval",
                "actions.cpu.saturate_psi_percent",
                "actions.cpu.saturate_utilization_percent",
                "actions.cpu.sustained_window",
                "actions.cpu.window_quantile",
                "actions.disk.enforcement",
                "actions.disk.headroom_percent",
                "actions.disk.pressure_free_percent",
                "actions.disk.pressure_kill_after",
                "actions.disk.pressure_poll_interval",
                "actions.disk.sample_interval",
                "actions.disk.soft_samples",
                "actions.environment",
                "actions.kill_grace",
                "actions.memory.enforcement",
                "actions.memory.headroom_percent",
                "actions.memory.min_reservation",
                "actions.memory.pressure_kill_after",
                "actions.memory.pressure_poll_interval",
                "actions.memory.pressure_stall_percent",
                "actions.memory.reserve",
                "actions.memory.sample_interval",
                "actions.memory.soft_samples",
                "actions.memory.soft_spike_percent",
                "actions.timeout",
            ]
        );
    }

    #[test]
    fn headroom_tuning_requires_a_positive_wait() {
        let parsed: ActionsConfig =
            toml::from_str("[headroom]\nwait = '5s'").expect("headroom config");
        assert_eq!(parsed.headroom.wait, NonZeroDuration::from_secs(5));
        assert!(toml::from_str::<ActionsConfig>("[headroom]\nwait = '0s'").is_err());
        assert!(toml::from_str::<ActionsConfig>("[headroom]\nmax_hold = '1m'").is_err());
    }
}
