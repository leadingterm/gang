//! Unified operation admission pipeline (`§5.3`).
//!
//! Replaces the three-stage decorator chain (`PlaceableActions → HistoricalResourceScheduler →
//! FittedActions`) with a single pure admission step:
//! 1. Validate original client properties against the current capacity catalog.
//! 2. Compute `QoS` CPU weight and optional gate-tier audit marker.
//! 3. Look up learned resource reservations from [`ResourceSketch`] (or cold-start defaults).
//! 4. Narrow the admitted fleets to those that may hold the learned memory demand, keeping them
//!    all when none may (ADR-70), and fit reservations to them.
//! 5. Deduplicate (with priority promotion) or insert into [`Operations`] and [`OperationQueue`].

use std::collections::BTreeMap;

use gang_config::ActionsConfig;
use gang_types::{
    ActionEnvironment, ActionResources, BuildId, CpuWeight, Digest, FleetCatalog, FleetSet,
    Mnemonic, OperationName, Refusal, SourceId, TargetLabel, property,
};
use thiserror::Error;

use crate::capacity::CapacityCatalog;
use crate::fitting::{
    ClientFloors, HistoryKeys, LearnedBounds, LearnedDemand, ValidatedProperties, fit_reservation,
    fleets_holding, lookup_history_keys, validate_properties,
};
use crate::operations::{
    AdmitError, AdmitOutcome, NewOperation, Now, OperationKey, Operations, canonical_platform_key,
};
use crate::qos::{self, GateAudit};
use crate::queue::OperationQueue;
use crate::servable::Servable;
use crate::sketch::{LiveUsage, MemoryDemand, ResourceSketch, SketchKey};
use crate::workers::WorkerRegistry;

/// Input parameters for admitting one `Execute` request into the scheduler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionRequest {
    /// Unique `REAPI` operation resource name.
    pub name: OperationName,
    /// Digest of the `REAPI` `Action`.
    pub action_digest: Digest,
    /// Canonical `<hash>/<size>` digest of the `REAPI` `Command` (for nameless sketch fallback).
    pub command_digest: String,
    /// Raw client `platform_properties`.
    pub platform_properties: BTreeMap<String, String>,
    /// Whether `ActionCache` lookup was skipped (`true` disables deduplication).
    pub skip_cache_lookup: bool,
    /// Whether writing the `ActionResult` to `ActionCache` is disabled.
    pub do_not_cache: bool,
    /// Authenticated first-creator source, if present.
    pub source: Option<SourceId>,
    /// First submitter's build identifier, if present.
    pub build: Option<BuildId>,
    /// Bazel target label from request metadata, if present.
    pub target: Option<TargetLabel>,
    /// Bazel mnemonic from request metadata, if present.
    pub mnemonic: Option<Mnemonic>,
    /// Client `ExecutionPolicy.priority`.
    pub priority: i32,
    /// Initial active client stream watcher count (normally `1` for `Execute`).
    pub initial_watchers: u32,
}

/// Per-operation admission metadata retained alongside [`Operation`](crate::operations::Operation)
/// for retries, escalation, and sketch observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionProfile {
    /// The history keys this action's reservation is learned from.
    pub history: HistoryKeys,
    /// Immutable original client resource floors.
    pub floors: ClientFloors,
    /// Reservation the last fit was asked for: learned from history or cold-start defaults, and
    /// floored by the operation's own escalation. Fitting bounds it by the capacity of the time.
    pub requested: ActionResources,
    /// Learned CPU demand before headroom from the last fit.
    pub cpu_demand: Option<u64>,
    /// CPU reservation in millicores before whole-worker physical-memory promotion.
    pub cpu_before_memory_fit: u64,
    /// Fleet chosen during the last fit.
    pub fitted_fleet: usize,
    /// Fleets whose declared properties match the client's exact and capability properties,
    /// whatever their capacity or the rootfs identities they serve.
    pub matching: FleetSet,
    /// Learned memory demand the candidates were last narrowed by.
    pub memory_demand: MemoryDemand,
}

impl ActionProfile {
    /// Fleets that accept the client's declared properties, serve its rootfs `pin` now and hold
    /// its floors at `catalog`'s capacity, before learned demand narrows them (ADR-70). Derived
    /// again at every refit, so a fleet that starts serving the pin or grows to hold a floor
    /// becomes admitted, and one that stops serving it no longer is.
    #[must_use]
    pub fn admitted(
        &self,
        catalog: &FleetCatalog,
        pin: &ActionEnvironment,
        workers: &WorkerRegistry,
    ) -> FleetSet {
        admitted_fleets(catalog, self.matching, self.floors, pin, workers)
    }

    /// Fleets that accept the client's declared properties and hold its floors at `catalog`'s
    /// capacity, whichever rootfs identities they serve: where the action could run once its pin
    /// is served again.
    #[must_use]
    pub fn eligible(&self, catalog: &FleetCatalog) -> FleetSet {
        eligible_fleets(catalog, self.matching, self.floors)
    }
}

fn admitted_fleets(
    catalog: &FleetCatalog,
    matching: FleetSet,
    floors: ClientFloors,
    pin: &ActionEnvironment,
    workers: &WorkerRegistry,
) -> FleetSet {
    let eligible = eligible_fleets(catalog, matching, floors);
    Servable::new(workers).fleets_serving(pin, eligible)
}

fn eligible_fleets(catalog: &FleetCatalog, matching: FleetSet, floors: ClientFloors) -> FleetSet {
    let mut eligible = FleetSet::EMPTY;
    for fleet in matching {
        if floors.fits_fleet(catalog, fleet) {
            eligible.insert(fleet);
        }
    }
    eligible
}

/// Successful outcome of [`admit_action`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmissionOutcome {
    /// A new operation was inserted into [`Operations`] and [`OperationQueue`].
    Inserted {
        /// Generation-checked handle of the newly admitted operation.
        key: OperationKey,
        /// Assigned monotonic admission sequence number.
        seq: u64,
        /// Assigned `cgroup` v2 CPU weight.
        cpu_weight: CpuWeight,
        /// Gate-tier audit marker when `priority >= 200`.
        gate_audit: Option<GateAudit>,
        /// Admission profile retained for escalation and sketch observation.
        profile: ActionProfile,
    },
    /// The request deduplicated onto an active non-terminal operation.
    Deduplicated {
        /// Handle of the existing active operation.
        key: OperationKey,
        /// The name the joining request asked for.
        joiner: OperationName,
        /// `true` when incoming priority strictly raised the existing operation's priority.
        promoted: bool,
        /// Effective priority after any promotion.
        priority: i32,
        /// Effective `cgroup` v2 CPU weight after any promotion.
        cpu_weight: CpuWeight,
        /// Gate-tier audit marker when the incoming request itself entered at gate priority.
        gate_audit: Option<GateAudit>,
    },
}

/// What admission reads besides the request: the configured action policy, the fleets' current
/// capacity catalog and the connected workers, whose rootfs identities decide which pins are
/// servable.
#[derive(Debug, Clone, Copy)]
pub struct AdmissionContext<'a> {
    /// Action policy: cold start, memory and disk minima.
    pub actions: &'a ActionsConfig,
    /// The fleets' current capacity facts.
    pub capacity: &'a CapacityCatalog,
    /// The connected workers.
    pub workers: &'a WorkerRegistry,
}

/// Errors returned by [`admit_action`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AdmissionError {
    /// No declared fleet accepts the client's original platform properties or floors.
    #[error("no fleet accepts this action: {0}")]
    Refused(Refusal),
    /// Registry insertion failed due to duplicate operation name or slab exhaustion.
    #[error(transparent)]
    Registry(#[from] AdmitError),
}

/// Admits one `Execute` request: validates client properties against `capacity.current()`,
/// computes `QoS` weight and gate audit, looks up learned/cold-start reservations bounded by the
/// `live` usage of the running attempts sharing a history key, fits to the admitted fleets and
/// observed capacity facts, and deduplicates or enqueues the operation (`§5.3`).
///
/// # Errors
///
/// Returns [`AdmissionError::Refused`] when no declared fleet satisfies the request, or
/// [`AdmissionError::Registry`] on duplicate operation name or slab exhaustion.
pub fn admit_action(
    request: AdmissionRequest,
    now: Now,
    context: &AdmissionContext<'_>,
    live: impl Fn(&SketchKey) -> LiveUsage,
    sketch: &mut ResourceSketch,
    operations: &mut Operations,
    queue: &mut OperationQueue,
) -> Result<AdmissionOutcome, AdmissionError> {
    let catalog = context.capacity.current();
    let (validated, environment) =
        validated_request(&request, catalog, Servable::new(context.workers))
            .map_err(AdmissionError::Refused)?;
    let gate_audit = qos::gate_audit(request.source, request.priority);
    let history = HistoryKeys::for_request(
        request.target.as_ref().map(TargetLabel::as_str),
        request.mnemonic.as_ref().map(Mnemonic::as_str),
        &request.command_digest,
    );
    let learned = lookup_history_keys(
        sketch,
        &history,
        history.key().map_or_else(LiveUsage::default, live),
        now.wall.as_unix_millis() / 1000,
        &context.actions.cold_start,
        LearnedBounds::for_candidates(catalog, &validated),
    );
    let matching = catalog.accepting(|key| validated.selectors.get(key).map(String::as_str));
    let admitted = admitted_fleets(
        catalog,
        matching,
        validated.floors,
        &environment,
        context.workers,
    );
    let candidates = fleets_holding(
        catalog,
        admitted,
        learned.memory_demand,
        context.capacity.memory_observed(),
    );

    let fit = fit_reservation(
        catalog,
        candidates,
        &validated.selectors,
        validated.floors,
        LearnedDemand {
            resources: learned.resources,
            cpu_demand: learned.cpu_demand,
        },
        context.actions.memory.min_reservation,
        context.actions.disk.min_reservation,
    )
    .map_err(AdmissionError::Refused)?;

    let profile = ActionProfile {
        history,
        floors: validated.floors,
        requested: learned.resources,
        cpu_demand: learned.cpu_demand,
        cpu_before_memory_fit: fit.cpu_before_memory_fit,
        fitted_fleet: fit.fleet,
        matching,
        memory_demand: learned.memory_demand,
    };

    let outcome = operations.admit(
        NewOperation {
            name: request.name,
            action_digest: request.action_digest,
            platform_key: operation_platform_key(&request.platform_properties),
            skip_cache_lookup: request.skip_cache_lookup,
            do_not_cache: request.do_not_cache,
            source: request.source,
            build: request.build,
            target: request.target,
            mnemonic: request.mnemonic,
            candidates,
            environment,
            priority: request.priority,
            has_explicit_cpu_floor: validated.floors.cpu_millicores.is_some(),
            reservation: fit.reservation,
            expected_cpu_millicores: fit.expected_cpu_millicores,
            learned_reservation: fit.learned_reservation,
            initial_watchers: request.initial_watchers,
        },
        now,
        queue,
    );

    admission_outcome(outcome, gate_audit, profile)
}

fn admission_outcome(
    outcome: AdmitOutcome,
    gate_audit: Option<GateAudit>,
    profile: ActionProfile,
) -> Result<AdmissionOutcome, AdmissionError> {
    match outcome {
        AdmitOutcome::Inserted {
            key,
            seq,
            cpu_weight,
        } => Ok(AdmissionOutcome::Inserted {
            key,
            seq,
            cpu_weight,
            gate_audit,
            profile,
        }),
        AdmitOutcome::Deduplicated {
            key,
            joiner,
            promoted,
            priority,
            cpu_weight,
        } => Ok(AdmissionOutcome::Deduplicated {
            key,
            joiner,
            promoted,
            priority,
            cpu_weight,
            gate_audit,
        }),
        AdmitOutcome::Rejected(err) => Err(AdmissionError::Registry(err)),
    }
}

/// The request's validated properties, restricted to the candidate fleets that serve its rootfs
/// pin, and the pin.
///
/// A request without a pin, or with one that is not an identity, is refused here; so is a pin
/// none of the request's candidate fleets serves, naming what is served, instead of waiting for
/// a worker that cannot come.
fn validated_request(
    request: &AdmissionRequest,
    catalog: &FleetCatalog,
    servable: Servable<'_>,
) -> Result<(ValidatedProperties, ActionEnvironment), Refusal> {
    let validate = |serving| {
        validate_properties(
            catalog,
            request
                .platform_properties
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
            serving,
        )
    };
    let pin = ActionEnvironment::pinned(
        request
            .platform_properties
            .get(property::ACTION_ENVIRONMENT)
            .map(String::as_str),
    )?;
    let unrestricted = validate(catalog.all_fleets())?;
    let serving = servable.fleets_serving(&pin, unrestricted.candidates);
    if serving.is_empty() {
        return Err(Refusal::Environment {
            requested: pin.to_string(),
            offered: servable.offered(unrestricted.candidates),
        });
    }
    Ok((validate(serving)?, pin))
}

fn operation_platform_key(properties: &BTreeMap<String, String>) -> String {
    canonical_platform_key(
        properties
            .iter()
            .filter(|(key, value)| {
                !gang_types::property::is_unmatched(key)
                    && !gang_types::Capability::is_unrequested(key, value)
            })
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use gang_clock::{Tick, Timestamp};
    use gang_types::{
        Bytes, FleetActionPolicy, FleetCatalog, FleetName, FleetProperties, Isa, Percent,
        Resources, property,
    };

    use std::num::NonZeroU64;

    use super::*;
    use crate::sketch::{Budget, Policy};

    /// No attempt is running.
    fn idle(_: &SketchKey) -> LiveUsage {
        LiveUsage::default()
    }

    fn now(secs: u64) -> Now {
        Now {
            tick: Tick::from_elapsed(Duration::from_secs(secs)),
            wall: Timestamp::from_unix_millis(secs * 1_000),
        }
    }

    fn context<'a>(
        actions: &'a ActionsConfig,
        capacity: &'a CapacityCatalog,
        workers: &'a WorkerRegistry,
    ) -> AdmissionContext<'a> {
        AdmissionContext {
            actions,
            capacity,
            workers,
        }
    }

    fn catalog() -> FleetCatalog {
        FleetCatalog::try_new(vec![FleetProperties::new(
            &FleetName::try_new("build-x86").expect("fleet"),
            Isa::X86_64,
            &"bwrap",
            &"host:test".parse().expect("env"),
            Resources {
                vcpus: 8,
                memory: Bytes::gib(16),
                disk: Bytes::gib(100),
            },
            &FleetActionPolicy::default(),
            std::iter::empty(),
        )])
        .expect("catalog")
    }

    /// The properties of a request for the test fleet, pinned to the rootfs it serves.
    fn pinned_properties() -> BTreeMap<String, String> {
        [
            (property::ISA.to_owned(), "x86-64".to_owned()),
            (
                property::ACTION_ENVIRONMENT.to_owned(),
                "host:test".to_owned(),
            ),
        ]
        .into_iter()
        .collect()
    }

    fn sketch() -> ResourceSketch {
        ResourceSketch::with_shards(
            Policy {
                headroom_percent: 20,
                cpu_reservation_percentile: Percent::from_percent(50),
                classes: Vec::new(),
                reserve_cpu: true,
                reserve_memory: true,
                reserve_disk: true,
                min_cpu_millicores: NonZeroU64::new(25).expect("nonzero"),
            },
            Budget {
                target: 8,
                mnemonic: 8,
                command: 8,
                probation: 8,
            },
            Duration::from_hours(24),
            Duration::from_hours(24),
            1,
        )
    }

    #[test]
    fn admit_action_inserts_with_gate_audit_and_deduplicates_with_promotion() {
        let cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let mut sk = sketch();
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let actions = ActionsConfig::default();

        let req1 = AdmissionRequest {
            name: OperationName::try_new("operations/op1").expect("name"),
            action_digest: Digest::from_bytes(b"action-1"),
            command_digest: "cmd-1".to_owned(),
            platform_properties: pinned_properties(),
            skip_cache_lookup: false,
            do_not_cache: false,
            source: SourceId::from_identity_str("local:alice"),
            build: None,
            target: Some(TargetLabel::try_new("//app:bin").expect("target")),
            mnemonic: Some(Mnemonic::try_new("Rustc").expect("mnemonic")),
            priority: 100,
            initial_watchers: 1,
        };

        let workers = WorkerRegistry::from_catalog(cap.current()).expect("workers");
        let context = context(&actions, &cap, &workers);
        let out1 = admit_action(req1, now(1), &context, idle, &mut sk, &mut ops, &mut queue)
            .expect("admit 1");
        let AdmissionOutcome::Inserted {
            key,
            cpu_weight,
            gate_audit,
            profile,
            ..
        } = out1
        else {
            panic!("expected insert");
        };
        assert_eq!(cpu_weight, CpuWeight::INTERACTIVE);
        assert!(gate_audit.is_none());
        assert_eq!(profile.fitted_fleet, 0);
        // Cold start applied (250m, 4GiB, 4GiB).
        let op = ops.get(key).expect("op");
        assert_eq!(op.reservation.cpu_millicores, 250);
        assert_eq!(op.reservation.memory, Bytes::gib(4));
        assert_eq!(op.reservation.disk, Bytes::gib(4));

        // Second request with harmless metadata and gate priority deduplicates & promotes.
        let req2 = AdmissionRequest {
            name: OperationName::try_new("operations/op2").expect("name"),
            action_digest: Digest::from_bytes(b"action-1"),
            command_digest: "cmd-1".to_owned(),
            platform_properties: pinned_properties(),
            skip_cache_lookup: false,
            do_not_cache: false,
            source: SourceId::from_identity_str("local:bob"),
            build: None,
            target: None,
            mnemonic: None,
            priority: 250,
            initial_watchers: 1,
        };

        let out2 = admit_action(req2, now(2), &context, idle, &mut sk, &mut ops, &mut queue)
            .expect("admit 2");
        let AdmissionOutcome::Deduplicated {
            key: dedup_key,
            joiner: _,
            promoted,
            priority,
            cpu_weight,
            gate_audit,
        } = out2
        else {
            panic!("expected dedup");
        };
        assert_eq!(dedup_key, key);
        assert!(promoted);
        assert_eq!(priority, 250);
        assert_eq!(cpu_weight, CpuWeight::GATE);
        assert!(gate_audit.is_some());
    }

    #[test]
    fn explicit_cpu_properties_set_the_initial_reservation_in_every_tier() {
        let cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let actions = ActionsConfig::default();
        for priority in [0, 100, 200] {
            for (floor, reserved_cpu) in [
                (None, 250),
                (Some((property::CPU_COUNT, "8")), 8_000),
                (Some((property::CPU_MILLICORES, "6000")), 6_000),
            ] {
                let mut properties = pinned_properties();
                if let Some((key, value)) = floor {
                    properties.insert(key.to_owned(), value.to_owned());
                }
                let request = AdmissionRequest {
                    name: OperationName::try_new("operations/floor").expect("name"),
                    action_digest: Digest::from_bytes(b"floor"),
                    command_digest: "floor".to_owned(),
                    platform_properties: properties,
                    skip_cache_lookup: false,
                    do_not_cache: false,
                    source: None,
                    build: None,
                    target: None,
                    mnemonic: None,
                    priority,
                    initial_watchers: 1,
                };
                let mut ops = Operations::new();
                let mut queue = OperationQueue::new(1).expect("queue");
                let workers = WorkerRegistry::from_catalog(cap.current()).expect("workers");
                let outcome = admit_action(
                    request,
                    now(1),
                    &context(&actions, &cap, &workers),
                    idle,
                    &mut sketch(),
                    &mut ops,
                    &mut queue,
                )
                .expect("admitted");
                let AdmissionOutcome::Inserted {
                    key,
                    gate_audit,
                    cpu_weight,
                    ..
                } = outcome
                else {
                    panic!("expected insert");
                };
                let op = ops.get(key).expect("operation");
                assert_eq!(op.has_explicit_cpu_floor, floor.is_some());
                assert_eq!(op.reservation.cpu_millicores, reserved_cpu);
                assert_eq!(
                    cpu_weight,
                    qos::weight_for_reservation(priority, reserved_cpu)
                );
                assert_eq!(gate_audit.is_some(), priority == 200);
            }
        }
    }

    fn pinned(name: &str, pin: &str) -> AdmissionRequest {
        AdmissionRequest {
            name: OperationName::try_new(name).expect("name"),
            action_digest: Digest::from_bytes(name.as_bytes()),
            command_digest: format!("cmd-{name}"),
            platform_properties: [
                (property::ISA.to_owned(), "x86-64".to_owned()),
                (property::ACTION_ENVIRONMENT.to_owned(), pin.to_owned()),
            ]
            .into_iter()
            .collect(),
            skip_cache_lookup: false,
            do_not_cache: false,
            source: None,
            build: None,
            target: None,
            mnemonic: None,
            priority: 100,
            initial_watchers: 1,
        }
    }

    fn admit_request(request: AdmissionRequest) -> Result<AdmissionOutcome, AdmissionError> {
        let cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let workers = WorkerRegistry::from_catalog(cap.current()).expect("workers");
        let actions = ActionsConfig::default();
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        admit_action(
            request,
            now(1),
            &context(&actions, &cap, &workers),
            idle,
            &mut sketch(),
            &mut ops,
            &mut queue,
        )
    }

    fn admit_pin(pin: &str) -> Result<AdmissionOutcome, AdmissionError> {
        let cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let workers = WorkerRegistry::from_catalog(cap.current()).expect("workers");
        let actions = ActionsConfig::default();
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        admit_action(
            pinned("operations/pinned", pin),
            now(1),
            &context(&actions, &cap, &workers),
            idle,
            &mut sketch(),
            &mut ops,
            &mut queue,
        )
    }

    #[test]
    fn a_pin_is_admitted_when_a_candidate_fleet_launches_it_and_refused_otherwise() {
        assert!(matches!(
            admit_pin("host:test"),
            Ok(AdmissionOutcome::Inserted { .. })
        ));
        assert!(matches!(
            admit_pin("host:retired"),
            Err(AdmissionError::Refused(Refusal::Environment { .. }))
        ));
        assert!(matches!(
            admit_pin("nonsense"),
            Err(AdmissionError::Refused(Refusal::InvalidEnvironment { .. }))
        ));
    }

    #[test]
    fn a_request_without_a_pin_is_refused_with_the_fix() {
        let mut request = pinned("operations/unpinned", "host:test");
        request
            .platform_properties
            .remove(property::ACTION_ENVIRONMENT);
        let Err(AdmissionError::Refused(refusal)) = admit_request(request) else {
            panic!("an unpinned request was admitted");
        };
        assert_eq!(refusal, Refusal::Unpinned);
        assert!(gang_types::Fix::fix(&refusal).is_some_and(|fix| fix.contains("gang setup")));
    }

    #[test]
    fn the_v0_4_10_cache_label_is_a_malformed_pin() {
        assert!(matches!(
            admit_pin("identity-roots-v1"),
            Err(AdmissionError::Refused(Refusal::InvalidEnvironment { requested }))
                if requested == "identity-roots-v1"
        ));
    }

    #[test]
    fn admit_action_refuses_unknown_property() {
        let cap = CapacityCatalog::new(catalog(), Percent::from_percent(90));
        let mut sk = sketch();
        let mut ops = Operations::new();
        let mut queue = OperationQueue::new(1).expect("queue");
        let actions = ActionsConfig::default();

        let req = AdmissionRequest {
            name: OperationName::try_new("operations/bad").expect("name"),
            action_digest: Digest::from_bytes(b"bad"),
            command_digest: "bad".to_owned(),
            platform_properties: pinned_properties()
                .into_iter()
                .chain([("unknown".to_owned(), "1".to_owned())])
                .collect(),
            skip_cache_lookup: false,
            do_not_cache: false,
            source: None,
            build: None,
            target: None,
            mnemonic: None,
            priority: 0,
            initial_watchers: 1,
        };

        let workers = WorkerRegistry::from_catalog(cap.current()).expect("workers");
        let context = context(&actions, &cap, &workers);
        let err = admit_action(req, now(1), &context, idle, &mut sk, &mut ops, &mut queue)
            .expect_err("refused");
        assert!(matches!(
            err,
            AdmissionError::Refused(Refusal::Unknown { .. })
        ));
    }
}
