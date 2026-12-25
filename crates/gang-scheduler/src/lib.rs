//! Pure scheduling domain for Gang's native execution engine.
//!
//! Owns the deterministic state machines for queue admission, `QoS` mapping, resource fitting,
//! worker capacity ledger, placement, learned resource/duration estimation, escalation, cordons,
//! attempt tracking, pressure policy, and snapshot/activity projections for both controller and
//! worker roles.
//!
//! This crate uses only `std`, lower-tier workspace contracts, `serde`, and `thiserror`, with no
//! Tokio runtime, I/O, or clock reads.

mod admission;
mod attempts;
mod backfill;
mod capacity;
mod cordons;
mod durations;
mod effects;
mod escalation;
mod fitting;
mod graces;
mod handoff;
mod history;
mod learned;
mod ledger;
mod listing;
mod live;
mod operations;
mod pending;
mod placement;
mod pressure;
mod qos;
mod queue;
mod rates;
mod scheduler;
mod servable;
mod sketch;
mod snapshot;
mod timers;
mod workers;

pub use admission::{
    ActionProfile, AdmissionContext, AdmissionError, AdmissionOutcome, AdmissionRequest,
    admit_action,
};
pub use attempts::{
    AcceptOutcome, AckTimeoutOutcome, Attempt, AttemptDeadlineOutcome, AttemptKey, AttemptPhase,
    AttemptUsage, AttemptUsageUpdate, Attempts, CancelOutcome, CompletedOutcome, CompletedReport,
    CompletionStatus, DeclineOutcome, DeclineReason, ExecutedOutcome, ExecutedReport,
    KillDirective, PublishEvent, TerminalFailure, Termination, WorkerFailure, WorkerFailureCode,
    WorkerFailureDetail, WorkerLossOutcome,
};
pub use backfill::{BackfillKind, BackfillLease, BackfillStop};
pub use capacity::{CapacityCatalog, FleetCapacity};
pub use cordons::{Census, CordonError, CordonRegistry};
pub use durations::ActionDurations;
pub use effects::{
    CancelCause, CompletedObservation, Effect, Effects, OperationUpdate, RequeueCause,
};
pub use escalation::{
    EscalationDecision, EscalationFailure, EscalationFailureReason, EscalationInput, KillCause,
    KillResource, classify_kill, evaluate_escalation,
};
pub use fitting::{
    ClientFloors, FittedPlan, HistoryKeys, LearnedDemand, ValidatedProperties, candidate_fleets,
    fit_reservation, fleets_holding, lookup_learned_or_cold_start, normalized_cpu_millicores,
    validate_properties,
};
pub use handoff::{ControllerHandOff, HandOffEffects, HandOffError, RehomeDirective, RehomeReason};
pub use history::{Histories, history_id, resource_key};
pub use learned::Learned;
pub use ledger::{LedgerError, WorkerLedger, cmp_reserved_cpu_fraction, ledger_capacity};
pub use listing::{fill_actions, project_actions};
pub use operations::{
    AdmitError, AdmitOutcome, ClientLessExpiry, CompleteError, DedupKey, DroppedOperation,
    NewOperation, Now, Operation, OperationKey, OperationStage, Operations, RetryCounts,
    UnwatchResult, canonical_platform_key,
};
pub use pending::{OldestQueued, PENDING_CELLS};
pub use placement::{
    PlacedAssignment, ScanSegment, compare_workers, is_eligible, place_operation,
    scan_queue_for_worker, select_worker_for_operation,
};
pub use pressure::{
    CPU_STARVATION_MIN_PSI_PERCENT, CPU_STARVATION_TIME_PERCENT, CpuStarvationMonitor,
    CpuStarvationSample, DISK_EMERGENCY_FLOOR_PERCENT, DiskPressureMonitor, DiskSample,
    GRAVEYARD_CREDIT_CAP_PERCENT, MemoryPressureMonitor, PressureCandidate, QuiescenceGate,
    SoftCeilingMonitor, SoftVerdict, disk_free_percent, disk_under_pressure, effective_free_bytes,
    graveyard_credit, parse_psi_total_us, pick_pressure_victim, reclaimable_bytes, soft_ceiling,
};
pub use qos::{
    GATE_PRIORITY_THRESHOLD, GateAudit, INTERACTIVE_PRIORITY_THRESHOLD, PriorityTier, classify,
    gate_audit, is_gate, weight, weight_for_reservation,
};
pub use queue::{HeadroomEvents, OperationQueue, QueueKey, ScanCounts};
pub use rates::{RatesError, SourceRates, execution_timing};
pub use scheduler::{
    Admission, ExecuteError, PolicyError, RegisterError, Scheduler, SchedulerPolicy,
    WorkerCompleted, WorkerEvent, WorkerExecuted,
};
pub use servable::Servable;
pub use sketch::{
    Budget, CPU_HIST_BUCKETS, CpuHist, DEFAULT_HALF_LIFE_HOURS, DEFAULT_HEADROOM_PERCENT,
    DEFAULT_MEMORY_BUDGET_BYTES, DEFAULT_WINDOW_DAYS, ENTRY_BYTES, Ending, Entry, Family,
    HIST_BUCKETS, Half, HintRow, Hist, LiveUsage, MemoryDemand, Observation, OperationPeaks,
    PROBATION_ENTRY_BYTES, Policy, ResourceGenerations, ResourceSketch, SHARDS, Shaped, SizeClass,
    SketchError, SketchKey, Snapshot, Stats,
};
pub use snapshot::{fill_snapshot, project_snapshot};
pub use timers::{DueTimer, TimerEffects, TimerKind, TimerQueue, TimerSubject, on_timer};
pub use workers::{
    AttemptCpuReport, DrainSources, FleetCpu, FleetIdleCapacity, HigherTierCpuLoad, IdleKind,
    IdleSlice, InstanceState, RegistrationError, TierCpuLoad, Worker, WorkerIdError, WorkerKey,
    WorkerLoadSnapshot, WorkerRegistration, WorkerRegistry, mint_random_worker_id, mint_worker_id,
};
