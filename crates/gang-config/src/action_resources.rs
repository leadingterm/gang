//! Typed action resource reservations and enforcement.

use std::fmt;
use std::num::NonZeroU32;

use gang_types::{
    BoundedBytes, HeadroomPercent, NonZeroBytes, NonZeroDuration, Percent, WorkerReads,
};
use serde::{Deserialize, Serialize};

/// A positive whole number of KiB.
pub type WholeKib = BoundedBytes<1024, 1, { u64::MAX / 1024 }>;
/// A memory reservation of at least 4 MiB, in whole KiB.
pub type MinReservation = BoundedBytes<1024, { 4 * 1024 }, { u64::MAX / 1024 }>;
/// A disk reservation of at least 1 MiB, in whole KiB.
pub type DiskMinReservation = BoundedBytes<1024, 1024, { u64::MAX / 1024 }>;

gang_types::string_enum! {
    /// How worker memory is enforced.
    pub enum MemoryEnforcement("memory enforcement") default Pressure {
        /// No userspace enforcement.
        None = "none",
        /// Kill under sustained pool pressure.
        Pressure = "pressure",
        /// Enforce a per-action userspace ceiling.
        Soft = "soft",
    }
}

gang_types::string_enum! {
    /// How worker disk is enforced.
    pub enum DiskEnforcement("disk enforcement") default Pressure {
        /// No enforcement or admission guard.
        None = "none",
        /// Admission guard only.
        Guard = "guard",
        /// Kill under sustained filesystem pressure.
        Pressure = "pressure",
        /// Enforce a per-action userspace ceiling.
        Soft = "soft",
    }
}

/// A scaling percentage strictly greater than 100.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct EscalationPercent(u32);

impl EscalationPercent {
    /// The default doubling percentage.
    pub const DEFAULT: Self = Self(200);
    /// Constructs a percentage greater than 100.
    ///
    /// # Errors
    /// Returns an error if the percentage is not greater than 100.
    pub fn try_new(value: u32) -> Result<Self, EscalationError> {
        if value > 100 {
            Ok(Self(value))
        } else {
            Err(EscalationError)
        }
    }
    /// Returns the percentage.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}
impl TryFrom<u32> for EscalationPercent {
    type Error = EscalationError;
    fn try_from(value: u32) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}
impl From<EscalationPercent> for u32 {
    fn from(value: EscalationPercent) -> Self {
        value.0
    }
}
/// An escalation percentage not greater than 100.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EscalationError;
impl fmt::Display for EscalationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("must be greater than 100")
    }
}
impl std::error::Error for EscalationError {}

/// Worker CPU reclamation and feedback settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, WorkerReads)]
#[serde(deny_unknown_fields, default)]
pub struct CpuTuning {
    /// Percentage of physical CPU withheld as headroom. Default: 15.
    #[worker_reads(worker)]
    pub headroom_percent: u8,
    /// Utilization percentage that latches saturation. Default: 85.
    #[worker_reads(worker)]
    pub saturate_utilization_percent: Percent,
    /// Utilization percentage at which saturation can clear. Default: 75.
    #[worker_reads(worker)]
    pub clear_utilization_percent: Percent,
    /// PSI percentage that latches saturation. Default: 10.
    #[worker_reads(worker)]
    pub saturate_psi_percent: Percent,
    /// PSI percentage at which saturation can clear. Default: 5.
    #[worker_reads(worker)]
    pub clear_psi_percent: Percent,
    /// Time constant for decreasing observed CPU. Default: 25 seconds.
    #[worker_reads(worker)]
    pub decay_window: NonZeroDuration,
    /// CPU sampling interval. Default: 1 second.
    #[worker_reads(worker)]
    pub sample_interval: NonZeroDuration,
    /// Trailing window over which an attempt's mean CPU burn is measured; it spans
    /// [`Self::MIN_WINDOW_SAMPLES`] to [`Self::MAX_WINDOW_SAMPLES`] sample intervals, since each
    /// attempt preallocates one slot per interval. Default: 10 seconds.
    #[worker_reads(worker)]
    pub sustained_window: NonZeroDuration,
    /// Percentile (1-100) of an attempt's window means that it reports as its CPU use for
    /// learning, so a burst that fills fewer than `100 - window_quantile` percent of the
    /// attempt's windows does not set its reservation. Default: 95.
    #[worker_reads(worker)]
    pub window_quantile: Percent,
    /// Minimum proportional increase for reporting live attempt usage. Default: 25.
    #[worker_reads(worker)]
    pub inflight_report_delta_percent: Percent,
    /// Maximum ratio of reserved to physical CPU when reclaiming. Default: 4.
    #[worker_reads(
        controller = "read only by the scheduler's reclamation ceiling (gang-scheduler/src/workers.rs:480)"
    )]
    pub max_reclaimed_cpu_ratio: NonZeroU32,
    /// Smallest CPU reservation, in millicores, that history teaches, so an action whose
    /// natural exits measured almost no CPU still reserves a little and never an unstated zero.
    /// Default: 25, the Kubernetes vertical pod autoscaler's default minimum CPU recommendation
    /// (`--pod-recommendation-min-cpu-millicores`); an action that has not yet been measured
    /// takes the larger `[actions.cold_start] cpu_millicores`.
    #[worker_reads(
        controller = "read only when the scheduler shapes a learned CPU reservation (gang-scheduler/src/sketch.rs)"
    )]
    pub min_reservation_millicores: NonZeroU32,
}

impl CpuTuning {
    /// Fewest sample intervals a sustained window may span: one interval is a single instant.
    pub const MIN_WINDOW_SAMPLES: u32 = 2;
    /// Most sample intervals a sustained window may span, bounding per-attempt memory.
    pub const MAX_WINDOW_SAMPLES: u32 = 600;

    /// Whether `sustained_window` spans [`Self::MIN_WINDOW_SAMPLES`] to
    /// [`Self::MAX_WINDOW_SAMPLES`] sample intervals.
    #[must_use]
    pub fn sustained_window_in_range(&self) -> bool {
        let window = self.sustained_window.get().as_nanos();
        let interval = self.sample_interval.get().as_nanos();
        let fewest = interval * u128::from(Self::MIN_WINDOW_SAMPLES);
        let most = interval * u128::from(Self::MAX_WINDOW_SAMPLES);
        (fewest..=most).contains(&window)
    }
}

impl Default for CpuTuning {
    fn default() -> Self {
        Self {
            headroom_percent: 15,
            saturate_utilization_percent: Percent::from_percent(85),
            clear_utilization_percent: Percent::from_percent(75),
            saturate_psi_percent: Percent::from_percent(10),
            clear_psi_percent: Percent::from_percent(5),
            decay_window: NonZeroDuration::from_secs(25),
            sample_interval: NonZeroDuration::from_secs(1),
            sustained_window: NonZeroDuration::from_secs(10),
            window_quantile: Percent::from_percent(95),
            inflight_report_delta_percent: Percent::from_percent(25),
            max_reclaimed_cpu_ratio: NonZeroU32::MIN.saturating_add(3),
            min_reservation_millicores: NonZeroU32::MIN.saturating_add(24),
        }
    }
}

/// Memory reservation and enforcement settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, WorkerReads)]
#[serde(deny_unknown_fields, default)]
pub struct MemoryTuning {
    /// `pressure`, `soft`, or `none`. Default: `pressure`.
    #[worker_reads(worker)]
    pub enforcement: MemoryEnforcement,
    /// Minimum nonzero action reservation, whole KiB and at least 4 MiB; must fit every fleet.
    /// Default: `64MiB`.
    #[worker_reads(worker)]
    pub min_reservation: MinReservation,
    /// Bytes withheld outside the pool in every mode; nonzero and below every fleet's memory.
    /// Also the pressure shortage watermark: pool available bytes must stay below it
    /// alongside sustained stalls for a pressure kill. Default: `1GiB`.
    #[worker_reads(worker)]
    pub reserve: NonZeroBytes,
    /// Pressure-mode interval stall percentage, 1 through 100. Default: 10.
    #[worker_reads(worker)]
    pub pressure_stall_percent: Percent,
    /// Pressure-mode polling interval, nonzero whole milliseconds. Default: `250ms`.
    #[worker_reads(worker)]
    pub pressure_poll_interval: NonZeroDuration,
    /// Sustained pressure before a pressure-mode kill, nonzero whole milliseconds. Default: `5s`.
    #[worker_reads(worker)]
    pub pressure_kill_after: NonZeroDuration,
    /// Action memory sampling interval, nonzero whole milliseconds. Default: `250ms`.
    #[worker_reads(worker)]
    pub sample_interval: NonZeroDuration,
    /// Memory-kill reservation multiplier in percent, greater than 100. Default: 200.
    #[worker_reads(
        controller = "read only by the scheduler's escalation (gang-scheduler/src/escalation.rs:231)"
    )]
    pub escalation_percent: EscalationPercent,
    /// Maximum memory resource requeues, at least one. Default: 8.
    #[worker_reads(
        controller = "read only by the scheduler's escalation (gang-scheduler/src/escalation.rs:230)"
    )]
    pub max_steps: NonZeroU32,
    /// Percentage above reservation for the soft-mode ceiling. Default: 20.
    #[worker_reads(worker)]
    pub headroom_percent: HeadroomPercent,
    /// Consecutive soft-mode ceiling breaches before a kill, at least one. Default: 2.
    #[worker_reads(worker)]
    pub soft_samples: NonZeroU32,
    /// Soft-mode immediate-kill percentage of the ceiling, greater than 100. Default: 200.
    #[worker_reads(worker)]
    pub soft_spike_percent: EscalationPercent,
}
impl Default for MemoryTuning {
    fn default() -> Self {
        Self {
            enforcement: MemoryEnforcement::Pressure,
            min_reservation: MinReservation::from_units(64 * 1024),
            reserve: NonZeroBytes::gib(1),
            pressure_stall_percent: Percent::from_percent(10),
            pressure_poll_interval: NonZeroDuration::from_millis(250),
            pressure_kill_after: NonZeroDuration::from_secs(5),
            sample_interval: NonZeroDuration::from_millis(250),
            escalation_percent: EscalationPercent::DEFAULT,
            max_steps: NonZeroU32::MIN.saturating_add(7),
            headroom_percent: HeadroomPercent::from_percent(20),
            soft_samples: NonZeroU32::MIN.saturating_add(1),
            soft_spike_percent: EscalationPercent::DEFAULT,
        }
    }
}

/// Disk reservation and enforcement settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, WorkerReads)]
#[serde(deny_unknown_fields, default)]
pub struct DiskTuning {
    /// `pressure`, `soft`, `guard`, or `none`. Default: `pressure`.
    #[worker_reads(worker)]
    pub enforcement: DiskEnforcement,
    /// Minimum nonzero reservation, whole KiB and at least 1 MiB; must fit every fleet.
    /// Default: `1GiB`.
    #[worker_reads(
        controller = "read only by the scheduler's disk admission (gang-scheduler/src/admission.rs:165)"
    )]
    pub min_reservation: DiskMinReservation,
    /// Pressure-mode free-space percentage threshold, 1 through 100. Default: 5.
    #[worker_reads(worker)]
    pub pressure_free_percent: Percent,
    /// Pressure-mode polling interval, nonzero whole milliseconds. Default: `2s`.
    #[worker_reads(worker)]
    pub pressure_poll_interval: NonZeroDuration,
    /// Sustained pressure before a pressure-mode kill, nonzero whole milliseconds. Default: `5s`.
    #[worker_reads(worker)]
    pub pressure_kill_after: NonZeroDuration,
    /// Action disk sampling interval, nonzero whole milliseconds. Default: `10s`.
    #[worker_reads(worker)]
    pub sample_interval: NonZeroDuration,
    /// Disk-kill reservation multiplier in percent, greater than 100. Default: 200.
    #[worker_reads(
        controller = "read only by the scheduler's escalation (gang-scheduler/src/escalation.rs:237)"
    )]
    pub escalation_percent: EscalationPercent,
    /// Maximum disk resource requeues, at least one. Default: 8.
    #[worker_reads(
        controller = "read only by the scheduler's escalation (gang-scheduler/src/escalation.rs:236)"
    )]
    pub max_steps: NonZeroU32,
    /// Percentage above reservation for the soft-mode ceiling. Default: 20.
    #[worker_reads(worker)]
    pub headroom_percent: HeadroomPercent,
    /// Consecutive soft-mode ceiling breaches before a kill, at least one. Default: 1.
    #[worker_reads(worker)]
    pub soft_samples: NonZeroU32,
}
impl Default for DiskTuning {
    fn default() -> Self {
        Self {
            enforcement: DiskEnforcement::Pressure,
            min_reservation: DiskMinReservation::from_units(1024 * 1024),
            pressure_free_percent: Percent::from_percent(5),
            pressure_poll_interval: NonZeroDuration::from_secs(2),
            pressure_kill_after: NonZeroDuration::from_secs(5),
            sample_interval: NonZeroDuration::from_secs(10),
            escalation_percent: EscalationPercent::DEFAULT,
            max_steps: NonZeroU32::MIN.saturating_add(7),
            headroom_percent: HeadroomPercent::from_percent(20),
            soft_samples: NonZeroU32::MIN,
        }
    }
}

/// Initial reservation before an action family has been measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, WorkerReads)]
#[serde(deny_unknown_fields, default)]
#[worker_reads(
    controller = "read only by the scheduler's cold-start reservation (gang-scheduler/src/fitting.rs:319)"
)]
pub struct ColdStartTuning {
    /// Whether to reserve resources for unmeasured actions. Default: true.
    pub enabled: bool,
    /// Reserved CPU in millicores, nonzero. Default: 250.
    pub cpu_millicores: NonZeroU32,
    /// Reserved memory, nonzero whole KiB. Default: `4GiB`.
    pub memory: WholeKib,
    /// Reserved disk, nonzero whole KiB. Default: `4GiB`.
    pub disk: WholeKib,
}
impl Default for ColdStartTuning {
    fn default() -> Self {
        Self {
            enabled: true,
            cpu_millicores: NonZeroU32::MIN.saturating_add(249),
            memory: WholeKib::from_units(4 * 1024 * 1024),
            disk: WholeKib::from_units(4 * 1024 * 1024),
        }
    }
}

#[cfg(test)]
mod tests {
    use gang_types::{WorkerReads, worker_paths};

    use super::{ColdStartTuning, CpuTuning, DiskTuning, MemoryTuning};

    #[test]
    fn worker_reads_pin_the_resource_classification() {
        let mut paths = Vec::new();
        worker_paths("cpu", CpuTuning::FIELDS, &mut paths);
        worker_paths("memory", MemoryTuning::FIELDS, &mut paths);
        worker_paths("disk", DiskTuning::FIELDS, &mut paths);
        worker_paths("cold_start", ColdStartTuning::FIELDS, &mut paths);
        paths.sort();
        assert_eq!(
            paths,
            [
                "cpu.clear_psi_percent",
                "cpu.clear_utilization_percent",
                "cpu.decay_window",
                "cpu.headroom_percent",
                "cpu.inflight_report_delta_percent",
                "cpu.sample_interval",
                "cpu.saturate_psi_percent",
                "cpu.saturate_utilization_percent",
                "cpu.sustained_window",
                "cpu.window_quantile",
                "disk.enforcement",
                "disk.headroom_percent",
                "disk.pressure_free_percent",
                "disk.pressure_kill_after",
                "disk.pressure_poll_interval",
                "disk.sample_interval",
                "disk.soft_samples",
                "memory.enforcement",
                "memory.headroom_percent",
                "memory.min_reservation",
                "memory.pressure_kill_after",
                "memory.pressure_poll_interval",
                "memory.pressure_stall_percent",
                "memory.reserve",
                "memory.sample_interval",
                "memory.soft_samples",
                "memory.soft_spike_percent",
            ]
        );
    }
}
