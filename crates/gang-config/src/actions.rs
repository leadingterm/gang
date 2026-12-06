//! Action scheduling, history, and resource policy.

use std::num::{NonZeroU8, NonZeroU32, NonZeroUsize};
use std::time::Duration;

use gang_types::{
    BoundedBytes, BoundedDuration, EnvironmentName, HeadroomPercent, NANOS_PER_SECOND,
    NonZeroBytes, NonZeroDuration, Percent, WorkerReads,
};
use serde::{Deserialize, Deserializer, Serialize};

use crate::{ColdStartTuning, CpuTuning, DiskTuning, MemoryTuning};

const NANOS_PER_DAY: u64 = 86_400 * NANOS_PER_SECOND;
/// A positive whole number of days.
pub type HistoryWindow = BoundedDuration<NANOS_PER_DAY, 1, { u64::MAX / NANOS_PER_DAY }>;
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
    /// How much longer a running attempt is expected to run, at least, once it has outlived its
    /// learned mean and every learned tail bound, when ranking which worker a hold pins; and how
    /// long past its projected drain a hold waits before it may re-pin. Default: `60s`.
    ///
    /// Such a guess never fixes a backfill shadow. One minute keeps a worker whose overdue attempt
    /// may end any moment ahead of workers learned to drain minutes later, without ranking it
    /// ahead of one learned to drain within the minute.
    pub overdue_horizon: NonZeroDuration,
    /// Share of a worker's CPU, memory or disk above which a blocked head needs a drained worker
    /// of its own and may take a hold beyond its tier's first. Default: 50.
    ///
    /// Two heads above half a worker in one dimension can never share a worker, and freed slack
    /// on a busy worker reaches them only once most of that worker has drained, so each needs its
    /// own drain. A head at or below half fits beside work of its own size and starts from slack
    /// that ordinary completions free; extra holds for it would only keep same-tier work off
    /// freed capacity.
    pub large_fraction: Percent,
    /// Holds one priority tier may keep in a fleet, its first included. Default: 4.
    ///
    /// Each hold can idle up to one worker while it drains, so this bounds a tier's drain cost at
    /// four workers; a fifth large head waits at most one drain longer than with unbounded holds.
    /// The fleet hold limit still caps all tiers together.
    pub max_holds_per_tier: NonZeroU32,
}

impl Default for HeadroomTuning {
    fn default() -> Self {
        Self {
            wait: NonZeroDuration::from_secs(30),
            max_backfill_preemptions: NonZeroU32::MIN,
            min_backfill_samples: NonZeroU32::MIN.saturating_add(4),
            backfill_cleanup_grace: NonZeroDuration::from_secs(15),
            overdue_horizon: NonZeroDuration::from_secs(60),
            large_fraction: Percent::from_percent(50),
            max_holds_per_tier: NonZeroU32::MIN.saturating_add(3),
        }
    }
}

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
            history_keys: NonZeroUsize::MIN.saturating_add(65_535),
            history_memory_budget: HistoryMemoryBudget::from_units(512 << 20),
            history_siblings: SiblingHistoryTuning::default(),
            history_flush_interval: NonZeroDuration::from_secs(30),
            retain_completed_for: WholeSeconds::from_units(3600),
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
